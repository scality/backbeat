'use strict';

const fs = require('fs');

const { getField } = require('../../lib/config/fields');
const { extensionName, switchSources } = require('./constants');

/**
 * Names where the switch of the extension comes from, for the startup log.
 *
 * The merge of BACKBEAT_CONFIG_OVERRIDES replaces the values of the parsed
 * config in place, so the parsed config does not tell the two sources apart.
 * The config file is read again for that. A file that changes between the
 * two reads gives a wrong name in one log line, and a file removed between
 * them stops the caller.
 *
 * The switch must be on: the caller runs only when the parsed config holds the
 * block. An empty block is a block. A null in the file is not one: an override
 * that merges over it creates the block.
 *
 * @param {string} configPath - path of the config file
 * @returns {string} one value of `switchSources`
 * @throws {Error} when the file cannot be read or parsed
 */
function findSwitchSource(configPath) {
    const config = JSON.parse(fs.readFileSync(configPath, { encoding: 'utf-8' }));
    const block = getField(config, ['extensions', extensionName]);
    const holdsBlock = block !== null && typeof block === 'object' && !Array.isArray(block);
    return holdsBlock ? switchSources.configFile : switchSources.overrides;
}

module.exports = { findSwitchSource };
