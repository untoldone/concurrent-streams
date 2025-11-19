const { Transform } = require('stream');
const { fork } = require('child_process');
const { EventEmitter } = require('events');

var workerIndex = 0;

class PoolWorker extends EventEmitter {
  constructor(modulePath) {
    super();

    this.id = workerIndex++;

    this.modulePath = modulePath;
    this.worker = fork('./worker.js', [this.modulePath]);
    this.workerMessageHandler = ({type, chunk}) => {
      switch(type) {
        case 'drain':
          // Worker available
          this.emit('drain');
          break;
        case 'pause':
          // Worker unavailable
          this.emit('pause');
          break;
        case 'close':
          // Worker done
          console.log("SHUTDOWN", this.id);
          this.worker.off('message', this.workerMessageHandler);
          this.emit('close');
          break;
        case 'chunk':
          // Item completed
          this.emit('chunk', chunk);
          break;
      }
    };
    this.worker.on('message', this.workerMessageHandler);
  }

  issueWork(chunk) {
    this._send({ type: 'chunk', chunk });
  }

  pause() {
    console.log("PAUSE", this.id);
    this._send({ type: 'pause' });
  }

  resume() {
    this._send({ type: 'resume' });
  }

  shutdown() {
    this._send({ type: 'shutdown' });
  }

  _send(body) {
    try {
      this.worker.send(body, (err) => {
        console.log("GOT", err)
        console.dir(err);
      });
    } catch(err) {
      console.dir(err);
    }
  }
}

class StreamWorkerPool {
  constructor(concurency, modulePath, itemCompletedCb) {
    this.availableWorkers = [];
    this.allWorkers = [];
    this.workQueue = [];
    this.modulePath = modulePath;
    this.itemCompletedCb = itemCompletedCb;
    this.completedCb = null;

    for(var i = 0; i < concurency; i++) {
      this._addWorker();
    }
  }

  _addWorker() {
    var worker = new PoolWorker(this.modulePath, this.itemCompletedCb);

    var drainHandler = () => this._workerAvailable(worker);
    var chunkHandler = (chunk) => {
      this.itemCompletedCb(chunk);
    }

    var pauseHandler = () => {
      var index = this.availableWorkers.indexOf(worker);
      this.availableWorkers.splice(index, 1);
    }

    var closeHandler = () => {
      console.log("CLOSING");
      worker.off('drain', drainHandler);
      worker.off('pause', pauseHandler);
      worker.off('close', closeHandler);
      worker.off('chunk', chunkHandler);

      var index = this.availableWorkers.indexOf(worker);
      this.availableWorkers.splice(index, 1);
      index = this.allWorkers.indexOf(worker);
      this.allWorkers.splice(index, 1);

      if(this.allWorkers.length === 0 && this.completedCb !== null) {
        this.completedCb();
      }
    }

    worker.on('drain', drainHandler);
    worker.on('pause', pauseHandler);
    worker.on('close', closeHandler);
    worker.on('chunk', chunkHandler);

    this.availableWorkers.push(worker);
    this.allWorkers.push(worker);
  }

  _workerAvailable(worker) {
    this.availableWorkers.push(worker);

    // Push outstanding work to newly available worker.
    // Note, if streams working correctly, this should never be more than 1 deep.
    while(this.workQueue.length > 0) {
      [item, next] = this.workQueue.pop();
      this.issueWork(item, next);
    }
  }

  issueWork(item, next) {
    // Load up first available worker before going to next worker
    var worker = this.availableWorkers[0];
    if (worker) {
      console.log("ISSUING", item, "TO", worker.id);
      worker.issueWork(item);
      setTimeout(() => next(), 0);
    } else {
      this.workQueue.push([item, next]);
    }
  }

  pause() {
    this.allWorkers.forEach((worker) => worker.pause());
  }

  resume() {
    this.allWorkers.forEach((worker) => worker.resume());
  }

  shutdown(completedCb) {
    this.completedCb = completedCb;
    this.allWorkers.forEach(function(worker) {
      worker.shutdown();
    });
  }
}

class WorkerTransform extends Transform {
  constructor(options) {
    super({
      objectMode: true,
      ...options
    });
    
    this.pool = new StreamWorkerPool(options.concurency, options.modulePath, this.safePush.bind(this));
    this.paused = false;
    this.nextTransformCb = null;
  }

  _transform(chunk, _, cb) {
    this.pool.issueWork(chunk, () => {
      if(!this.paused) {
        cb();
      } else {
        this.nextTransformCb = cb;
      }
    });
  }

  safePush(chunk) {
    var ok = this.push(chunk);
    if(!ok) {
      console.log("paused");
      this.pool.pause();
      this.paused = true;
    }
  }

  _final(cb) {
    this.pool.shutdown(cb);
  }

  // See https://stackoverflow.com/a/43811543/704936 -- undocumented pattern, but
  // we need to know when to pause given back-pressure in transform.
  _read(size) {
    console.log("resumed");
    if (this.paused) {
      this.pool.resume();
      this.paused = false;
    }

    if (this.nextTransformCb !== null) {
      this.nextTransformCb();
      this.nextTransformCb = null;
    } else {
      super._read(size);
    }
  }
}

/**
 * Creates a Transform that executes concurrently using workers
 * 
 * @param {number} concurency The number of workers.
 * @param {string} modulePath Absolute path to transform module's js code. Export must be a function that takes a Readable stream and returns a Writable stream.
 */
module.exports = WorkerTransform;
