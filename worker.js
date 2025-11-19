const { Readable, Writable } = require('stream');

const streamFactoryModulePath = process.argv[2];
const streamFactory = require(streamFactoryModulePath);

var inputQueue = [],
    inputPaused = true,
    started = false,
    outputPaused = false,
    outputNextCb = null,
    workerInputStream,
    workerOutputStream;

var processInput = () => {
  var ok = true;
  while(inputQueue.length > 0 && ok) {
    ok = workerInputStream.push(inputQueue.shift());
  }

  if(ok === false) {
    inputPaused = true;
    process.send({ type: 'pause' });
  }
}

var hander = ({type, chunk}) => {
  switch(type) {
    case 'pause':
      outputPaused = true;
      break;
    case 'resume':
      outputPaused = false;
      if(outputNextCb) {
        outputNextCb();
      }
      break;
    case 'chunk':
      inputQueue.push(chunk);
      if(!inputPaused) {
        processInput();
      }
      break;
    case 'shutdown':
      inputQueue.push(null);
      if(!inputPaused) {
        processInput();
      }
      break;
  }
}
process.on('message', hander);

workerInputStream = new Readable({
  read(_) {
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

workerInputStream.on('drain', () => {
  process.send({ type: 'drain' });
});

workerOutputStream = new Writable({
  write(chunk, _, cb) {
    process.send({ type: 'chunk', chunk });
    if (!outputPaused) {
      cb();
    } else {
      outputNextCb = cb;
    }
  },
  destroy(err, cb) {
    process.send({type: 'close' });
    process.off('message', hander);
    cb();
  },
  objectMode: true,
  autoDestroy: true
});

streamFactory(workerInputStream).pipe(workerOutputStream)
