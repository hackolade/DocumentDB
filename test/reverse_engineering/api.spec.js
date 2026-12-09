const { describe, it, mock } = require('node:test');
const assert = require('node:assert');
const bson = require('bson');

const orderId = new bson.ObjectId();
const customerId = new bson.ObjectId();
const documents = [{ _id: orderId, customerId, total: 1.5, createdAt: new bson.Timestamp({ t: 1, i: 1 }) }];

mock.module('../../shared/mongoDbClient.js', {
	namedExports: {
		connect: async () => ({
			getBuildInfo: async () => ({ version: '5.0.0' }),
			getCount: async () => documents.length,
			getRandomDocuments: async () => documents,
			getIndexes: async () => [],
		}),
		close: () => {},
	},
});

mock.module('../../shared/getDocDbClientInstance.js', {
	namedExports: {
		getDocDbClientInstance: async () => ({
			getCluster: async () => {
				throw new Error('No AWS credentials');
			},
		}),
	},
});

const { getDbCollectionsData } = require('../../reverse_engineering/api');

const logger = { clear() {}, log() {}, progress() {} };

describe('getDbCollectionsData', () => {
	it('keeps ObjectId fields for relationships and leaves ObjectId and Timestamp out of the JSON schema', async () => {
		const data = {
			recordSamplingSettings: { active: 'absolute', absolute: { value: 10 } },
			fieldInference: { active: 'alphabetical' },
			includeEmptyCollection: true,
			collectionData: { dataBaseNames: ['shop'], collections: { shop: ['orders'] } },
		};

		const [collection] = await new Promise((resolve, reject) => {
			getDbCollectionsData(data, logger, (error, result) => (error ? reject(error) : resolve(result)));
		});

		assert.deepStrictEqual(collection.relationshipDocuments, [{ _id: orderId, customerId }]);
		assert.deepStrictEqual(collection.validation.jsonSchema, {
			properties: { total: { type: 'numeric', mode: 'double' } },
		});
	});
});
