const assert = require('assert');
const sinon = require('sinon');
const werelogs = require('werelogs');

const { ObjectMD } = require('@scality/arsenal').models;
const ActionQueueEntry = require('../../../lib/models/ActionQueueEntry');
const { LifecycleMetrics } = require('../../../extensions/lifecycle/LifecycleMetrics');
const LifecycleUpdateTransitionTask = require('../../../extensions/lifecycle/tasks/LifecycleUpdateTransitionTask');

const { GarbageCollectorProducerMock, BackbeatMetadataProxyMock, ProcessorMock } = require('../mocks');
const { errors } = require('@scality/arsenal');

describe('LifecycleUpdateTransitionTask', () => {
    let backbeatMetadataProxyClient;
    let gcProducer;
    let objectProcessor;
    let mdObj;
    let actionEntry;
    let oldLocation;
    let newLocation;
    let task;
    beforeEach(() => {
        oldLocation = [
            {
                key: 'oldLocationKey',
                size: 10,
                start: 0,
                dataStoreName: 'oldLocationName',
                dataStoreType: 'aws_s3',
                dataStoreETag: 'oldETag',
                dataStoreVersionId: 'oldVersionId',
            },
        ];
        newLocation = [
            {
                key: 'newLocationKey',
                size: 20,
                start: 0,
                dataStoreName: 'newLocationName',
                dataStoreType: 'gcp',
                dataStoreETag: 'newETag',
                dataStoreVersionId: 'newVersionId',
            },
        ];

        backbeatMetadataProxyClient = new BackbeatMetadataProxyMock();
        gcProducer = new GarbageCollectorProducerMock();
        objectProcessor = new ProcessorMock(
            null,
            null,
            null,
            backbeatMetadataProxyClient,
            gcProducer,
            null,
            null,
            new werelogs.Logger('test:LifecycleUpdateTransitionTask'),
        );
        mdObj = new ObjectMD();
        mdObj
            .setLocation(oldLocation)
            .setTransitionInProgress(true)
            .setContentMd5('1ccc7006b902a4d30ec26e9ddcf759d8')
            .setLastModified('1970-01-01T00:00:00.000Z');
        backbeatMetadataProxyClient.setMdObj(mdObj);
        actionEntry = ActionQueueEntry.create('copyLocation')
            .setAttribute('target', {
                bucket: 'somebucket',
                key: 'somekey',
                eTag: '"1ccc7006b902a4d30ec26e9ddcf759d8"',
                lastModified: '1970-01-01T00:00:00.000Z',
            })
            .setSuccess({ location: newLocation });
        task = new LifecycleUpdateTransitionTask(objectProcessor);
    });

    it('should transition location in metadata', done => {
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.deepStrictEqual(receivedMd.location, newLocation);
            const receivedGcEntry = gcProducer.getReceivedEntry();
            assert.strictEqual(receivedGcEntry.getActionType(), 'deleteData');
            assert.deepStrictEqual(receivedGcEntry.getAttribute('target.locations'), oldLocation);
            done();
        });
    });

    it('should not transition location in metadata and should GC new location if eTag does not match', done => {
        actionEntry.setAttribute('target.eTag', '"6713e7cf89b6b16d5abf11d1fabac587"');
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.strictEqual(receivedMd, null);
            const receivedGcEntry = gcProducer.getReceivedEntry();
            assert.strictEqual(receivedGcEntry.getActionType(), 'deleteData');
            assert.deepStrictEqual(receivedGcEntry.getAttribute('target.locations'), newLocation);
            done();
        });
    });

    it('should not update metadata nor GC anything if location does not change', done => {
        mdObj.setLocation(newLocation);
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.strictEqual(receivedMd, null);
            const receivedGcEntry = gcProducer.getReceivedEntry();
            assert.strictEqual(receivedGcEntry, null);
            done();
        });
    });

    it('should not transition location in metadata and should GC new location if LastModified does not match', done => {
        actionEntry.setAttribute('target.lastModified', '1970-01-01T00:00:00.001Z');
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.strictEqual(receivedMd, null);
            const receivedGcEntry = gcProducer.getReceivedEntry();
            assert.strictEqual(receivedGcEntry.getActionType(), 'deleteData');
            assert.deepStrictEqual(receivedGcEntry.getAttribute('target.locations'), newLocation);
            done();
        });
    });

    it('should transition location in metadata if LastModified is not provided as a check', done => {
        actionEntry.setAttribute('target', {
            bucket: 'somebucket',
            key: 'somekey',
            eTag: '"1ccc7006b902a4d30ec26e9ddcf759d8"',
            lastModified: undefined,
        });
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.deepStrictEqual(receivedMd.location, newLocation);
            const receivedGcEntry = gcProducer.getReceivedEntry();
            assert.strictEqual(receivedGcEntry.getActionType(), 'deleteData');
            assert.deepStrictEqual(receivedGcEntry.getAttribute('target.locations'), oldLocation);
            done();
        });
    });

    it('should set the storage class to the location transitioned to', done => {
        mdObj.setDataStoreName('oldLocationName');
        actionEntry.setAttribute('toLocation', 'newLocationName');
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.strictEqual(receivedMd.dataStoreName, 'newLocationName');
            assert.strictEqual(receivedMd['x-amz-storage-class'], 'newLocationName');
            done();
        });
    });

    it('should set the storage class to STANDARD when the data was pulled from a CRR location', done => {
        // the class of an object transitioned on the source names a location of the source
        mdObj
            .setDataStoreName('location-crr-source')
            .setLocation([Object.assign({}, oldLocation[0], { dataStoreName: 'location-crr-source' })])
            .setAmzStorageClass('sourceLocationName');
        actionEntry.setAttribute('toLocation', 'newLocationName');
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.strictEqual(receivedMd.dataStoreName, 'newLocationName');
            assert.strictEqual(receivedMd['x-amz-storage-class'], 'STANDARD');
            done();
        });
    });

    it('should update metadata but not GC the from-location when it is a CRR location', done => {
        const crrLocation = [Object.assign({}, oldLocation[0], { dataStoreName: 'location-crr-source' })];
        mdObj.setLocation(crrLocation);
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.deepStrictEqual(receivedMd.location, newLocation);
            assert.strictEqual(gcProducer.getReceivedEntry(), null);
            done();
        });
    });

    it('should not GC anything for a multipart object on a CRR location', done => {
        const crrPart = Object.assign({}, oldLocation[0], { key: 'crrKey', dataStoreName: 'location-crr-source' });
        const secondCrrPart = Object.assign({}, crrPart, { key: 'crrKey2', start: 10 });
        mdObj.setLocation([crrPart, secondCrrPart]);
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            assert.strictEqual(gcProducer.getReceivedEntry(), null);
            done();
        });
    });

    it('should still GC the new location on rollback even if the from-location is a CRR location', done => {
        mdObj.setLocation([Object.assign({}, oldLocation[0], { dataStoreName: 'location-crr-source' })]);
        actionEntry.setAttribute('target.eTag', '"6713e7cf89b6b16d5abf11d1fabac587"');
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            assert.strictEqual(backbeatMetadataProxyClient.getReceivedMd(), null);
            const receivedGcEntry = gcProducer.getReceivedEntry();
            assert.deepStrictEqual(receivedGcEntry.getAttribute('target.locations'), newLocation);
            done();
        });
    });

    it('should report a pull replication completed on the location pulled from', done => {
        const completedMetric = sinon.stub(LifecycleMetrics, 'onLifecycleCompleted');
        actionEntry
            .setAttribute('site', 'location-crr-source')
            .setAttribute('toLocation', 'newLocationName')
            .setAttribute('metrics', { origin: 'pullReplication' });
        task.processActionEntry(actionEntry, err => {
            completedMetric.restore();
            assert.ifError(err);
            sinon.assert.calledOnceWithExactly(
                completedMetric,
                sinon.match.any,
                'pullReplication',
                'location-crr-source',
                sinon.match.number,
            );
            done();
        });
    });

    it('should reset transition-in-progress flag when transition fails', done => {
        actionEntry.setError(errors.InternalError);
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.deepStrictEqual(receivedMd['x-amz-meta-scal-s3-transition-attempt'], 1);
            assert.deepStrictEqual(receivedMd['x-amz-scal-transition-in-progress'], false);
            done();
        });
    });

    it('should increment transition attempt count when transition fails', done => {
        actionEntry.setError(errors.InternalError);
        mdObj.setUserMetadata({ 'x-amz-meta-scal-s3-transition-attempt': 2 });
        task.processActionEntry(actionEntry, err => {
            assert.ifError(err);
            const receivedMd = backbeatMetadataProxyClient.getReceivedMd();
            assert.deepStrictEqual(receivedMd['x-amz-meta-scal-s3-transition-attempt'], 3);
            done();
        });
    });

    // pull replication actions are published by the queue populator,
    // which only knows the object owner's canonical id
    describe('account id resolution', () => {
        it('should not look up the account id when the entry has one', done => {
            actionEntry.setAttribute('target.accountId', '000000000042');
            actionEntry.setAttribute('target.owner', 'some-canonical-id');
            task.processActionEntry(actionEntry, err => {
                assert.ifError(err);
                assert.strictEqual(objectProcessor.accountIdLookups, 0);
                done();
            });
        });

        it('should resolve the account id from the owner canonical id', done => {
            objectProcessor.setAccountId('some-canonical-id', '000000000042');
            actionEntry.setAttribute('target.owner', 'some-canonical-id');
            task.processActionEntry(actionEntry, err => {
                assert.ifError(err);
                assert.strictEqual(objectProcessor.accountIdLookups, 1);
                assert.strictEqual(actionEntry.getAttribute('target.accountId'), '000000000042');
                // the garbage collection entry must not resolve it again
                const receivedGcEntry = gcProducer.getReceivedEntry();
                assert.strictEqual(receivedGcEntry.getAttribute('target.accountId'), '000000000042');
                done();
            });
        });

        it('should fail the entry when the account id cannot be resolved', done => {
            actionEntry.setAttribute('target.owner', 'unknown-canonical-id');
            task.processActionEntry(actionEntry, err => {
                assert(err);
                assert.strictEqual(backbeatMetadataProxyClient.getReceivedMd(), null);
                done();
            });
        });
    });
});
