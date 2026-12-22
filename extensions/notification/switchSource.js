const { applyConfigOverrides } = require('../../lib/config/configOverrides');
const { envVarMappings } = require('../../lib/config/envOverrides');
const { getField } = require('../../lib/config/fields');
const { notificationConfigJoiSchema } = require('./NotificationConfigValidator');
const { extensionName, switchSources } = require('./constants');

const KEY = 'skipTenantRules';

/**
 * Logs, when the skipTenantRules switch is on, where it was set.
 *
 * The parsed config does not keep which source set a value, and the loader
 * applies the variable derived from the schema first, then the generic
 * overrides, which win. So the overrides come first here, then the derived
 * variable, and the config file is the only source left when neither holds it.
 *
 * @param {Object} notifConfig - parsed config of the notification extension
 * @param {Logger} log - logger
 * @param {Object} [env] - environment to read the sources from
 * @returns {undefined}
 */
function logSkipTenantRulesSwitch(notifConfig, log, env = process.env) {
    if (notifConfig[KEY] !== true) {
        return;
    }
    const mappings = envVarMappings(notificationConfigJoiSchema, ['extensions', extensionName]);
    const derivedName = [...mappings.entries()]
        .find(([, { path }]) => path.length === 1 && path[0] === KEY)[0];

    let source = switchSources.configFile;
    if (getField(applyConfigOverrides({}, [], env), ['extensions', extensionName, KEY]) !== undefined) {
        source = switchSources.overrides;
    } else if (env[derivedName]) {
        source = derivedName;
    }
    log.info('notification skipTenantRules switch is on', { source });
}

module.exports = { logSkipTenantRulesSwitch };
