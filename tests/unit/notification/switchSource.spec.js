const sinon = require('sinon');

const DERIVED_NAME = 'EXTENSIONS_NOTIFICATION_SKIP_TENANT_RULES';
const OVERRIDES_NAME = 'BACKBEAT_CONFIG_OVERRIDES';
const LINE = 'notification skipTenantRules switch is on';

describe('notification switchSource ::', () => {
    let logSkipTenantRulesSwitch;
    let log;

    before(() => {
        ({ logSkipTenantRulesSwitch } = require('../../../extensions/notification/switchSource'));
    });

    beforeEach(() => {
        log = { info: sinon.spy() };
    });

    afterEach(() => {
        sinon.restore();
    });

    [
        { description: 'no key', notifConfig: {} },
        { description: 'false', notifConfig: { skipTenantRules: false } },
    ].forEach(({ description, notifConfig }) => {
        it(`should log nothing when the switch is off (${description})`, () => {
            logSkipTenantRulesSwitch(notifConfig, log, {});
            sinon.assert.notCalled(log.info);
        });
    });

    it('should name the config file when no variable holds the switch', () => {
        logSkipTenantRulesSwitch({ skipTenantRules: true }, log, {});
        sinon.assert.calledOnceWithExactly(log.info, LINE, { source: 'config file' });
    });

    it('should name the config file when the derived variable is empty', () => {
        logSkipTenantRulesSwitch({ skipTenantRules: true }, log, { [DERIVED_NAME]: '' });
        sinon.assert.calledOnceWithExactly(log.info, LINE, { source: 'config file' });
    });

    it('should name the derived variable when it is set', () => {
        logSkipTenantRulesSwitch({ skipTenantRules: true }, log, { [DERIVED_NAME]: 'true' });
        sinon.assert.calledOnceWithExactly(log.info, LINE, { source: DERIVED_NAME });
    });

    it('should name the derived variable when the overrides hold other keys only', () => {
        const env = {
            [DERIVED_NAME]: 'true',
            [OVERRIDES_NAME]: JSON.stringify({ extensions: { notification: { topic: 't' } } }),
        };
        logSkipTenantRulesSwitch({ skipTenantRules: true }, log, env);
        sinon.assert.calledOnceWithExactly(log.info, LINE, { source: DERIVED_NAME });
    });

    it('should name the overrides when they hold the switch, also with the derived variable set', () => {
        const env = {
            [DERIVED_NAME]: 'true',
            [OVERRIDES_NAME]: JSON.stringify({
                extensions: { notification: { skipTenantRules: true } },
            }),
        };
        logSkipTenantRulesSwitch({ skipTenantRules: true }, log, env);
        sinon.assert.calledOnceWithExactly(log.info, LINE, { source: OVERRIDES_NAME });
    });
});
