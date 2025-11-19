const { EventEmitter } = require('events');

class ChildController extends EventEmitter {
  constructor() {
    super();

    process.on('message', this._handleParentMessage);
  }

  send(body) {
    this._sendControl('message', body);
  }

  pause() {
    this._sendControl('pauseParent');
  }

  resume() {
    this._sendControl('resumeParent');
  }

  destroy() {
    process.off('message', this._handleParentMessage);
  }

  
  _sendControl(type, body) {
    if (body === undefined) {
      process.send({ type });
    } else {
      process.send({ type, body });
    }
  }

  _handleParentMessage = (message) => {
    let { type, body } = message;
    this.emit(type, body);
  }
}

module.exports = ParentController;