const path = require('path');
const { fork } = require('child_process');
const { EventEmitter } = require('events');

class Worker extends EventEmitter {
  constructor(modulePath, args) {
    super();

    console.log("!@#@#$", args)

    this._child = fork(path.resolve(__dirname, './entry.js'), [modulePath, ...args]);
    this.on('message', this._handleChildMessage);
    this.on('exit', () => this.emit('exit'));
  }

  send(body) {
    this._sendControl('message', body);
  }

  pauseChild() {
    this._sendControl('pauseChild');
  }

  resumeChild() {
    this._sendControl('resumeChild');
  }

  _sendControl(type, body) {
    if (body === undefined) {
      this._child.send({ type });
    } else {
      this._child.send({ type, body });
    }
  }

  _handleChildMessage = (message) => {
    let { type, body } = message;
    this.emit(type, body);
  }
}

module.exports = Worker;