/**
 * Location stripping stage the connector pipelines end with
 * @param {number} threshold - content-length from which locations are stripped
 * @returns {object} `$set` stage
 */
function locationStrippingStage(threshold) {
    return {
        $set: {
            fullDocument: {
                $cond: {
                    if: { $gte: ['$fullDocument.value.content-length', threshold] },
                    then: {
                        $setField: {
                            field: 'value',
                            input: '$fullDocument',
                            value: { $unsetField: { field: 'location', input: '$fullDocument.value' } },
                        },
                    },
                    else: '$fullDocument',
                },
            },
            updateDescription: {
                $cond: {
                    if: { $gte: ['$updateDescription.updatedFields.value.content-length', threshold] },
                    then: {
                        $setField: {
                            field: 'updatedFields',
                            input: '$updateDescription',
                            value: {
                                $setField: {
                                    field: 'value',
                                    input: '$updateDescription.updatedFields',
                                    value: {
                                        $unsetField: {
                                            field: 'location',
                                            input: '$updateDescription.updatedFields.value',
                                        },
                                    },
                                },
                            },
                        },
                    },
                    else: '$updateDescription',
                },
            },
        },
    };
}

module.exports = locationStrippingStage;
