const { Readable, Writable } = require('stream');

module.exports = function(controller, streamModulePath, ...args) {
  console.log("GETTING", args);
  const streamModule = require(streamModulePath);

  let inputStreamPaused = false;
  let inputStream = new Readable({
    read(_) {
      if(inputStreamPaused) {
        inputStreamPaused = false;
        controller.resume();
      }

      if(inputPaused) {
        if (!started) {
          started = true
        } else {
          process.send({ type: 'drain' });
        }
        inputPaused = false;
      }

      processInput();
    },
    objectMode: true
  });

  let outputPaused = false;
  let outputResumedCb = null;
  let outputStream = new Writable({
    write(chunk, _, cb) {
      controller.send(chunk);
      if (!outputPaused) {
        cb();
      } else {
        outputResumedCb = cb;
      }
    },
    destroy(err, cb) {
      controller.destroy();
      cb();
    },
    objectMode: true,
    autoDestroy: true
  });

  controller.on('message', (data) => {
    let ok = inputStream.push(data);
    if(!ok && !inputStreamPaused) {
      inputStreamPaused = true;
      controller.pause();
    }
  });

  controller.on('pauseChild', () => {
    outputPaused = true;
  });

  controller.on('resumeChild', () => {
    outputPaused = false;
    if(outputResumedCb !== null) {
      outputResumedCb();
      outputResumedCb = null;
    }
  });

  streamModule(inputStream).pipe(outputStream);
}