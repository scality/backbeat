'use strict';

const assert = require('assert');
const { promisify } = require('util');
const sinon = require('sinon');
const { ObjectMD, BucketInfo } = require('@scality/arsenal').models;
const { VersionID } = require('@scality/arsenal').versioning;
const VID_SEP = require('@scality/arsenal').versioning.VersioningConstants.VersionId.Separator;

const config = require('../../config.json');
const MongoQueueProcessor = require('../../../extensions/mongoProcessor/MongoQueueProcessor');
const fakeLogger = require('../../utils/fakeLogger');

const REPLICATION_GROUP_ID = 'RG001';
const LOCATION = 'us-east-1';
const COLD_LOCATION = 'cold-location';
// isCRR in conf/locationConfig.json: data still to be pulled from the source
const CRR_LOCATION = 'location-crr-source';
const KEY = 'pull-replication-key';

// the mock client hands back the very document it was given, so what it
// cannot show is how mongo lays versions out and what it gives back
describe('MongoQueueProcessor in dr mode against mongodb', function drMongo() {
    this.timeout(30000);

    let mqp;
    let mongoClient;
    let bucket;
    let bucketId = 0;

    before(async () => {
        mqp = new MongoQueueProcessor(
            config.kafka,
            { ...config.extensions.mongoProcessor, mode: 'dr' },
            {
                ...config.queuePopulator.mongo,
                replicaSet: 'rs0',
                writeConcern: 'majority',
                database: `pullreplication${Date.now()}`,
                replicationGroupId: REPLICATION_GROUP_ID,
            },
            {},
        );
        mqp._mProducer = { publishMetrics: () => {}, close: () => {} };
        mqp._bootstrapList = [];
        mongoClient = mqp._mongoClient;
        await promisify(mongoClient.setup.bind(mongoClient))();
    });

    after(async () => {
        await mongoClient.db.dropDatabase();
        await promisify(mongoClient.close.bind(mongoClient))();
    });

    beforeEach(async () => {
        bucketId += 1;
        bucket = `pull-replication-bucket-${bucketId}`;
        const bucketInfo = new BucketInfo(
            bucket,
            'owner-id',
            'owner',
            new Date().toJSON(),
            BucketInfo.currentModelVersion(),
        );
        bucketInfo.setLocationConstraint(LOCATION);
        bucketInfo.setVersioningConfiguration({ Status: 'Enabled' });
        await promisify(mongoClient.createBucket.bind(mongoClient))(bucket, bucketInfo, fakeLogger);
    });

    afterEach(() => sinon.restore());

    function coldObject(versionId, fields = {}) {
        const objmd = new ObjectMD()
            .setKey(KEY)
            .setContentLength(1024)
            .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
            .setLastModified('2026-09-01T10:00:00.000Z')
            .setAmzStorageClass(COLD_LOCATION)
            .setDataStoreName(COLD_LOCATION)
            .setArchive({ archiveInfo: { archiveId: `archive-${versionId || 'null'}`, archiveVersion: 1 } });
        if (versionId) {
            objmd.setVersionId(versionId);
        }
        const value = { ...objmd.getValue(), ...fields };
        // the source pipeline strips the placement
        delete value.location;
        return value;
    }

    function hotObject(versionId, dataStoreName) {
        return new ObjectMD()
            .setKey(KEY)
            .setContentLength(1024)
            .setContentMd5('9e107d9d372bb6826bd81d3542a419d6')
            .setLastModified('2026-09-01T10:00:00.000Z')
            .setDataStoreName(dataStoreName)
            .setLocation([{ key: KEY, size: 1024, start: 0, dataStoreName, dataStoreVersionId: versionId }])
            .setVersionId(versionId)
            .getValue();
    }

    // the entry the source pipeline produces for the document stored under
    // `documentKey`
    function replicate(documentKey, value) {
        return promisify(mqp.processKafkaEntry.bind(mqp))({
            value: JSON.stringify({ type: 'put', bucket, key: documentKey, value }),
        });
    }

    function replicateDelete(versionId) {
        return promisify(mqp.processKafkaEntry.bind(mqp))({
            value: JSON.stringify({ type: 'del', bucket, key: versionId ? `${KEY}${VID_SEP}${versionId}` : KEY }),
        });
    }

    function getObject(versionId) {
        return promisify(mongoClient.getObject.bind(mongoClient))(
            bucket,
            KEY,
            versionId ? { versionId } : {},
            fakeLogger,
        );
    }

    // a null master is moved into a version document of its own once a new
    // version is put over it, and the master then follows the new version
    [
        {
            title: 'written while versioning was suspended',
            nullVersionId: VersionID.generateVersionId('', REPLICATION_GROUP_ID),
            master: versionId => coldObject(versionId, { isNull: true }),
        },
        {
            title: 'written before versioning was enabled',
            nullVersionId: VersionID.getInfVid(REPLICATION_GROUP_ID),
            master: () => coldObject(undefined),
        },
    ].forEach(({ title, nullVersionId, master }) =>
        it(`should keep a null version ${title} once a newer one replicates`, async () => {
            const newVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);

            const nullMaster = master(nullVersionId);
            await replicate(KEY, nullMaster);
            await replicate(`${KEY}${VID_SEP}${nullVersionId}`, {
                ...nullMaster,
                versionId: nullVersionId,
                isNull: true,
                originOp: 's3:StoreNullVersion',
            });
            const newVersion = coldObject(newVersionId, { nullVersionId });
            await replicate(`${KEY}${VID_SEP}${newVersionId}`, newVersion);
            await replicate(KEY, newVersion);

            const nullVersion = await getObject(nullVersionId);
            assert.strictEqual(nullVersion.isNull, true);
            assert.deepStrictEqual(nullVersion.archive, nullMaster.archive);
            assert.strictEqual((await getObject(newVersionId)).versionId, newVersionId);
            assert.strictEqual((await getObject()).versionId, newVersionId);
        }),
    );

    [
        { title: 'a version', versioned: true },
        { title: 'an object with no version of its own', versioned: false },
    ].forEach(({ title, versioned }) =>
        it(`should leave the document unchanged on a replayed entry for ${title}`, async () => {
            const versionId = versioned ? VersionID.generateVersionId('', REPLICATION_GROUP_ID) : undefined;
            const documentKey = versionId ? `${KEY}${VID_SEP}${versionId}` : KEY;
            // a dotted key is escaped when stored, and unescaped when read back
            const value = coldObject(versionId, { tags: { 'dotted.key': 'value' } });

            await replicate(documentKey, value);
            const written = await getObject(versionId);
            await replicate(documentKey, value);

            assert.deepStrictEqual(await getObject(versionId), written);
        }),
    );

    describe('the deletion of a null version written while versioning was suspended', () => {
        let nullVersionId;

        beforeEach(() => {
            nullVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);
        });

        it('should delete its version document when the entry only names the master', async () => {
            await replicate(KEY, coldObject(nullVersionId, { isNull: true }));
            await replicateDelete();

            await assert.rejects(getObject(), err => err.is.NoSuchKey);
            await assert.rejects(getObject(nullVersionId), err => err.is.NoSuchKey);
        });

        it('should accept an entry for its version, then one for the master', async () => {
            await replicate(KEY, coldObject(nullVersionId, { isNull: true }));
            await replicateDelete(nullVersionId);
            await replicateDelete();

            await assert.rejects(getObject(), err => err.is.NoSuchKey);
        });

        it('should keep the older versions', async () => {
            const versionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);
            const deleteMarkerVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);
            nullVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);

            await replicate(`${KEY}${VID_SEP}${versionId}`, coldObject(versionId));
            await replicate(
                `${KEY}${VID_SEP}${deleteMarkerVersionId}`,
                coldObject(deleteMarkerVersionId, { isDeleteMarker: true }),
            );
            await replicate(KEY, coldObject(nullVersionId, { isNull: true }));
            await replicateDelete();

            await assert.rejects(getObject(nullVersionId), err => err.is.NoSuchKey);
            assert.strictEqual((await getObject()).versionId, deleteMarkerVersionId);
            assert.strictEqual((await getObject(versionId)).versionId, versionId);
        });
    });

    describe('a version whose data is not pulled yet', () => {
        it('should not be visible as the object', async () => {
            const versionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);

            await replicate(`${KEY}${VID_SEP}${versionId}`, hotObject(versionId, CRR_LOCATION));

            assert.strictEqual((await getObject(versionId)).dataStoreName, CRR_LOCATION);
            await assert.rejects(getObject(), err => err.is.NoSuchKey);
        });

        it('should leave the object on the previous version', async () => {
            const localVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);
            const crrVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);

            await replicate(`${KEY}${VID_SEP}${localVersionId}`, hotObject(localVersionId, LOCATION));
            await replicate(`${KEY}${VID_SEP}${crrVersionId}`, hotObject(crrVersionId, CRR_LOCATION));

            assert.strictEqual((await getObject()).versionId, localVersionId);
        });

        it('should not become the object when the latest version is deleted', async () => {
            const oldVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);
            const crrVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);
            const latestVersionId = VersionID.generateVersionId('', REPLICATION_GROUP_ID);

            await replicate(`${KEY}${VID_SEP}${oldVersionId}`, hotObject(oldVersionId, LOCATION));
            await replicate(`${KEY}${VID_SEP}${crrVersionId}`, hotObject(crrVersionId, CRR_LOCATION));
            await replicate(`${KEY}${VID_SEP}${latestVersionId}`, hotObject(latestVersionId, LOCATION));
            await replicateDelete(latestVersionId);

            assert.strictEqual((await getObject()).versionId, oldVersionId);
        });
    });
});
