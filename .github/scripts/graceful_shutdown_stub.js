'use strict';

// Stand-in for a service entry file, used by check_image_graceful_shutdown.sh:
// takes a while to "drain" on SIGTERM, then exits 0.
const DRAIN_MS = 2000;

console.log('stub: started');
process.on('SIGTERM', () => {
    console.log('stub: SIGTERM');
    setTimeout(() => {
        console.log('stub: drained');
        process.exit(0);
    }, DRAIN_MS);
});
setInterval(() => {}, 1000);
