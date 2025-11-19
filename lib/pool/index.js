const { EventEmitter } = require('events');
const Worker = require('../worker');

class Pool extends EventEmitter {
  constructor(concurrency, modulePath, args) {
    super();

    this._workers = [];
    this._availableWorkers = [];

    for(let i = 0; i < concurrency; i++) {
      console.log("ADDING WORKER WITH ARGS", args)
      this._addWorker(modulePath, args);
    }
  }

  send(body) {
    let worker = this._availableWorkers[0];
    worker.send(body);
  }
  
  sendAll(body) {
    this._workers.forEach((worker) => {
      worker.send(body);
    });
  }

  _addWorker(modulePath, args) {
        
    console.log("!!!", args);

    let worker = new Worker(modulePath, args);
    let messageHandler = (body) => this.emit('message', body);
    let pauseParentHandler = () => {
      let index = this._availableWorkers.indexOf(worker);
      this._availableWorkers.splice(index, 1);

      if(this._availableWorkers.length === 0) {
        this.emit('pause');
      }
    }
    let resumeParentHandler = () => {
      this._availableWorkers.push(worker);

      if(this._availableWorkers.length === 1) {
        this.emit('resume');
      }
    }
    let exitHandler = () => {
      let index = this._availableWorkers.indexOf(worker);
      this._availableWorkers.splice(index, 1);

      index = this._workers.indexOf(worker);
      this._workers.splice(index, 1);

      worker.off('message', messageHandler);
      worker.off('pauseParent', pauseParentHandler);
      worker.off('resumeParent', resumeParentHandler);
      worker.off('exit', exitHandler);

      if(this._workers.length === 0) {
        this.emit('exit');
      }
    }

    worker.on('message', messageHandler);
    worker.on('pauseParent', pauseParentHandler);
    worker.on('resumeParent', resumeParentHandler);
    worker.on('exit', exitHandler);

    this._workers.push(worker);
    this._availableWorkers.push(worker);
  }
}

module.exports = Pool;