const { describe, it, mock } = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const { Readable } = require('node:stream');

class MongoCompatibilityError extends Error {}

class MongoClient extends EventEmitter {
	connect() {
		this.emit('serverDescriptionChanged', {
			newDescription: { error: new MongoCompatibilityError('reports maximum wire version 7') },
		});
		return new Promise(() => {});
	}

	async close() {}
}

mock.module('mongodb', { namedExports: { MongoClient, MongoCompatibilityError } });

const { connect } = require('../../shared/mongoDbClient');

const connectionInfo = {
	host: 'cluster.docdb.amazonaws.com',
	port: 27017,
	username: 'user',
	password: 'password',
	sslType: 'Off',
};

describe('connect', () => {
	it('fails at once with a plain message on a server older than MongoDB 4.4', async () => {
		await assert.rejects(connect(connectionInfo), /Hackolade Studio supports DocumentDB 5.0 and later/u);
	});
});

describe('getRandomDocuments', () => {
	it('samples a collection smaller than the sample size', async () => {
		const documents = [{ orderId: 1 }, { orderId: 2 }];
		// Driver cursors are not streams. They only offer stream().
		const db = {
			admin: () => ({ serverInfo: async () => ({ version: '5.0.0' }) }),
			collection: () => ({
				countDocuments: async () => documents.length,
				aggregate: () => ({ stream: () => Readable.from(documents) }),
			}),
		};
		mock.method(MongoClient.prototype, 'connect', async () => ({ db: () => db }));

		const connection = await connect(connectionInfo);

		assert.deepStrictEqual(
			await connection.getRandomDocuments('shop', 'orders', { query: {}, sort: {}, limit: 5 }),
			documents,
		);
	});
});
