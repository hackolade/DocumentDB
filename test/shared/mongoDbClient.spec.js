const { describe, it, mock } = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');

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

describe('connect', () => {
	it('fails at once with a plain message on a server older than MongoDB 4.4', async () => {
		await assert.rejects(
			connect({
				host: 'cluster.docdb.amazonaws.com',
				port: 27017,
				username: 'user',
				password: 'password',
				sslType: 'Off',
			}),
			/Hackolade Studio supports DocumentDB 5.0 and later/u,
		);
	});
});
