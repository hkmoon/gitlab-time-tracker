const async = require('async');
const crypto = require('crypto');

/**
 * base model
 */
class base {
    /**
     * construct
     * @param config
     */
    constructor(config) {
        this.config = config;

        this.url = config.get('url').endsWith('/') ? config.get('url') : `${config.get('url')}/`;
        this.token = config.get('token');

        this._perPage = this.config ? this.config.get('_perPage') : 100;
        this._parallel = this.config ? this.config.get('_parallel') : 4;
        this._timeout = this.config && this.config.get('_requestTimeout') ? this.config.get('_requestTimeout') : 30000;
        this._retries = this.config && this.config.get('_requestRetries') !== undefined ? this.config.get('_requestRetries') : 2;
        this._maxConcurrent = this.config && this.config.get('_maxRequestConcurrency') ? this.config.get('_maxRequestConcurrency') : 4;
        this._spacing = this.config && this.config.get('_requestSpacing') !== undefined ? this.config.get('_requestSpacing') : 100;
        this._proxy = this.config && this.config.get('proxy') ? this.config.get('proxy') : undefined;
        this._insecure = this.config && this.config.get('unsecure') ? this.config.get('unsecure') : false;
    }

    /**
     * query the given path
     * @param path
     * @param data
     * @returns {*}
     */
    post(path, data) {
        let key = base.createDumpKey(path, data);
        if (this.config.dump) return this.getDump(key);

        data.private_token = this.token;

        return this.request(`${this.url}${path}`, {
            method: 'POST',
            json: true,
            body: JSON.stringify(data),
            insecure: this._insecure,
            proxy: this._proxy,
            resolveWithFullResponse: true,
            headers: {
                'PRIVATE-TOKEN': this.token
            }
        }, key, 0); // never retry a POST, it is not idempotent
    }

    /**
     * perform a fetch that rejects when GitLab doesn't reply within the
     * configured timeout instead of hanging forever, and retries transient
     * failures (timeout, network error, 429/5xx) with a growing delay
     * @param url
     * @param options
     * @param dumpKey
     * @param retries
     * @returns {Promise}
     */
    request(url, options, dumpKey, retries = this._retries) {
        return base.acquireSlot(this._maxConcurrent, this._spacing)
            .then(() => this.fetchWithTimeout(url, options).then(
                response => { base.releaseSlot(); return response; },
                error => { base.releaseSlot(); throw error; }))
            .then(response => {
                if (response.ok === false && (response.status === 429 || response.status >= 500) && retries > 0) {
                    return this.retryRequest(url, options, dumpKey, retries, base.retryAfter(response));
                }

                if (this.config.get('_createDump')) this.setDump(response, dumpKey);
                return response;
            }, error => {
                if (retries > 0) return this.retryRequest(url, options, dumpKey, retries);
                throw error;
            });
    }

    /**
     * perform a single fetch that rejects when GitLab doesn't reply
     * within the configured timeout instead of hanging forever
     * @param url
     * @param options
     * @returns {Promise}
     */
    fetchWithTimeout(url, options) {
        return new Promise((resolve, reject) => {
            let controller = typeof AbortController === 'undefined' ? null : new AbortController();
            if (controller) options.signal = controller.signal;

            let timedOut = false;
            let timer = setTimeout(() => {
                timedOut = true;
                if (controller) controller.abort();
                else reject(this.timeoutError(url));
            }, this._timeout);

            fetch(url, options).then(response => {
                clearTimeout(timer);
                resolve(response);
            }).catch(e => {
                clearTimeout(timer);
                reject(timedOut ? this.timeoutError(url) : e);
            });
        });
    }

    /**
     * wait before retrying the given request; uses the server's
     * Retry-After delay when given one, a growing backoff otherwise
     * @param url
     * @param options
     * @param dumpKey
     * @param retries
     * @param delay
     * @returns {Promise}
     */
    retryRequest(url, options, dumpKey, retries, delay = null) {
        if (delay === null) delay = (this._retries - retries + 1) * 2000;

        return new Promise(r => setTimeout(r, delay))
            .then(() => this.request(url, options, dumpKey, retries - 1));
    }

    /**
     * delay in ms requested by the server via the Retry-After header,
     * or null if it didn't send a usable one
     * @param response
     * @returns {?number}
     */
    static retryAfter(response) {
        let seconds = parseInt(response.headers.get('retry-after'), 10);
        return seconds > 0 ? Math.min(seconds, 60) * 1000 : null;
    }

    /**
     * wait for a slot in the app-wide request queue; at most `limit`
     * requests run at once and starts are `spacing` ms apart, so GitLab's
     * rate limiting isn't triggered no matter how parallel the callers are
     * @param limit
     * @param spacing
     * @returns {Promise}
     */
    static acquireSlot(limit, spacing) {
        return new Promise(resolve => {
            base._queue.pending.push({ resolve, limit, spacing });
            base.pumpQueue();
        });
    }

    /**
     * give a request slot back to the queue
     */
    static releaseSlot() {
        base._queue.active -= 1;
        base.pumpQueue();
    }

    /**
     * start queued requests while the limit and spacing allow it
     */
    static pumpQueue() {
        let queue = base._queue;

        while (queue.pending.length > 0) {
            let next = queue.pending[0];
            if (queue.active >= next.limit) return;

            let wait = queue.nextStart - Date.now();
            if (wait > 0) {
                if (!queue.timer) queue.timer = setTimeout(() => {
                    queue.timer = null;
                    base.pumpQueue();
                }, wait);
                return;
            }

            queue.pending.shift();
            queue.active += 1;
            queue.nextStart = Date.now() + next.spacing;
            next.resolve();
        }
    }

    /**
     * error for a request that ran into the timeout
     * @param url
     * @returns {Error}
     */
    timeoutError(url) {
        return new Error(`GitLab is not responding (no reply within ${Math.round(this._timeout / 1000)}s): ${url.split('?')[0]}`);
    }

    /**
     * validate a paginated response and parse its body, rejecting with a
     * descriptive error on HTTP errors, invalid JSON or non-list bodies
     * @param response
     * @param path
     * @returns {Promise}
     */
    parseList(response, path) {
        if (response && response.ok === false) {
            return Promise.reject(new Error(`GitLab request failed for "${path.split('?')[0]}": ${response.status} ${response.statusText}`));
        }

        return response.json()
            .catch(() => Promise.reject(new Error(`GitLab returned an invalid response for "${path.split('?')[0]}" (HTTP ${response.status})`)))
            .then(data => {
                if (!Array.isArray(data)) {
                    let hint = data && data.message ? `: ${JSON.stringify(data.message)}` : '';
                    return Promise.reject(new Error(`GitLab returned an unexpected response for "${path.split('?')[0]}"${hint}`));
                }
                return data;
            });
    }

    /**
     * query the given path
     * @param path
     * @param page
     * @param perPage
     * @returns {Promise}
     */
    get(path, page = 1, perPage = this._perPage) {
        let key = base.createDumpKey(path, page, perPage);
        if (this.config.dump) return this.getDump(key);

        path += (path.includes('?') ? '&' : '?') + `private_token=${this.token}`;
        path += `&page=${page}&per_page=${perPage}`;

        return this.request(`${this.url}${path}`, {
            json: true,
            insecure: this._insecure,
            proxy: this._proxy,
            resolveWithFullResponse: true,
            headers: {
                'PRIVATE-TOKEN': this.token
            }
        }, key);
    }

    /**
     * query the given path and paginate automatically and in parallel
     * through all available pages
     * @param path
     * @param perPage
     * @param runners
     * @returns {Promise}
     */
    all(path, perPage = this._perPage, runners = this._parallel) {
        let collect = [];

        return this.get(path, 1, perPage).then(response => this.parseList(response, path).then(data => {
            data.forEach(item => collect.push(item));

            // the header is a string and can be missing on some endpoints
            let pages = parseInt(response.headers.get('x-total-pages'), 10);

            if (!(pages > 1)) return collect;

            let tasks = base.createGetTasks(path, pages, 2, perPage);
            return this.getParallel(tasks, collect, runners).then(() => collect);
        }));
    }

    /**
     * perform the given worker function on the given tasks in parallel
     * @param tasks
     * @param worker
     * @param runners
     * @returns {Promise}
     */
    parallel(tasks, worker, runners = this._parallel) {
        return new Promise((resolve, reject) => {
            async.eachLimit(Array.from(tasks), runners, worker, error => {
                if (error) return reject(error);
                resolve();
            });
        });
    }

    /**
     * make multiple get requests by the given tasks and apply the
     * data to the given set
     * @param tasks
     * @param collect
     * @param runners
     * @returns {Promise}
     */
    getParallel(tasks, collect = [], runners = this._parallel) {
        return this.parallel(tasks, (task, done) => {
            this.get(task.path, task.page, task.perPage)
                .then(response => this.parseList(response, task.path))
                .then(items => {
                items.forEach(item => collect.push(item));
                done();
            }).catch(error => done(error));
        }, runners);
    }

    /**
     * save the given response to dump
     * @param response
     * @param key
     */
    setDump(response, key) {
        this.config.setDump(key, {
            headers: Object.fromEntries(response.headers.entries()),
            body: response.body
        });
    }

    /**
     * get from dump
     * @param key
     * @returns {Promise}
     */
    getDump(key) {
        return new Promise(r => r(this.config.getDump(key)));
    }

    /**
     * create a task list to get all pages from
     * the given path
     * @param path
     * @param to
     * @param from
     * @param perPage
     * @returns {Array}
     */
    static createGetTasks(path, to, from = 2, perPage = this._perPage) {
        let tasks = [];

        for (let i = from; i <= to; i++) {
            tasks.push({path, perPage, page: i})
        }

        return tasks;
    }

    /**
     * create a key representing a request
     * @param args
     */
    static createDumpKey(...args) {
        return crypto.createHash('md5').update(JSON.stringify(args)).digest("hex");
    }
}

// one queue shared by every model instance so the whole app stays
// below the request limit, however parallel the callers are
base._queue = { active: 0, pending: [], nextStart: 0, timer: null };

module.exports = base;