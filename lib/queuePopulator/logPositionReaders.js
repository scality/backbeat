const RaftLogReader = require('./RaftLogReader');

// The log sources whose reader gives the position of a record in the log. An
// extension that needs the position runs only on these log sources.
module.exports = { bucketd: RaftLogReader };
