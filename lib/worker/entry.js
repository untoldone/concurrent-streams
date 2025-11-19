const ChildController = require('./index.js');
console.log("REQUIRING", process.argv[2], "WITH ARGS", process.argv.slice(3))
const modulePath = process.argv[2];
const workerModule = require(modulePath);

const controller = new ChildController();

workerModule(controller, ...process.argv.slice(3));
