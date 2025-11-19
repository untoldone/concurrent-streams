const path = require('path');
const { EventEmitter } = require('events');
const Pool = require('../pool');

class StreamPool extends EventEmitter {
  constructor(concurrency, modulePath, args) {
    super();

    this._pool = new Pool(concurrency, path.resolve(__dirname, './stream_worker.js'), [modulePath, ...args]);

    this._exitCb = null;

    let messageHandler = (item) => this.emit('message', item);
    let pauseHandler = () => this.emit('pause');
    let resumeHandler = () => this.emit('resume');
    this._pool.on('message', messageHandler);
    this._pool.on('pause', pauseHandler);
    this._pool.on('resume', resumeHandler);
    this._pool.once('exit', () => {
      this._pool.off('message', messageHandler);
      this._pool.off('pause', pauseHandler);
      this._pool.off('resume', resumeHandler);
      if(this._exitCb !== null) {
        this._exitCb();
      }
    });
  }

  send(item) {
    this._pool.send(item);
  }

  pauseChild() {
    this._pool.pauseChild;
  }

  resumeChild() {
    this._pool.resumeChild;
  }

  shutdown(cb) {
    this._exitCb = cb;
    this._pool.sendAll(null);
  }
}

module.exports = StreamPool;