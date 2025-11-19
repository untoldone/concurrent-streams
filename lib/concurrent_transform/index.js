const { Transform } = require('stream');
const StreamPool = require('../stream_pool');

class ConcurrentTransform extends Transform {
  constructor(options) {
    super({ objectMode: true });

    this._pool = new StreamPool(options.concurency, options.modulePath, []);
    this._inputPaused = false;
    this._outputPaused = false;
    this._inputResumedCb = null;

    this._pool.on('pause', () => {
      this._inputPaused = true;
    });

    this._pool.on('resume', () => {
      this._inputPaused = false;
      if(this._inputResumedCb !== null) {
        this._inputResumedCb();
        this._inputResumedCb = null;
      }
    });

    this._pool.on('message', (item) => {
      let ok = this.push(item);
      if(!ok) {
        this._outputPaused = true;
        this._pool.pauseChild();
      }
    });
  }

  _transform(chunk, _, cb) {
    this._pool.send(chunk);
    if(this._inputPaused) {
      this._inputResumedCb = cb;
    } else {
      cb();
    }
  }


  _final(cb) {
    this._pool.shutdown(cb);
  }

  // See https://stackoverflow.com/a/43811543/704936 -- undocumented pattern, but
  // we need to know when to pause given back-pressure in transform.
  _read(size) {
    if (this._outputPaused) {
      this._pool.resumeChild();
      this._outputPaused = false;
    }

    super._read(size);
  }
}

module.exports = ConcurrentTransform;