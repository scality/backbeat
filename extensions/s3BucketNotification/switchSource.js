'use strict';

const { extensionName, switchSources } = require('./constants');

/**
 * Names where the switch of the extension comes from, for the startup log.
 *
 * The parsed config does not record which source set the block: the merge of
 * BACKBEAT_CONFIG_OVERRIDES leaves no trace of what the file held. The config
 * keeps a copy of the file as written, and this helper reads that copy.
 *
 * The switch must be on: the caller runs only when the parsed config holds the
 * block. An empty block is a block. A null in the file is not one: an override
 * that merges over it creates the block.
 *
 * @param {Config} config - the loaded configuration
 * @returns {string} one value of `switchSources`
 */
function findSwitchSource(config) {
    const block = config.getConfigFileField(['extensions', extensionName]);
    const holdsBlock = block !== null && typeof block === 'object' && !Array.isArray(block);
    return holdsBlock ? switchSources.configFile : switchSources.overrides;
}

module.exports = { findSwitchSource };
