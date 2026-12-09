const { describe, it, mock } = require('node:test');
const assert = require('node:assert');
const bson = require('bson');

const insertedDocuments = [];
const connection = {
	createCollection: async () => {},
	getCollection: () => ({
		createIndex: async () => {},
		insertOne: async document => insertedDocuments.push(document),
	}),
};

mock.module('../../shared/mongoDbClient.js', {
	namedExports: {
		connect: async () => connection,
		close: () => {},
	},
});

const { applyToInstance } = require('../../forward_engineering/helpers/applyToInstanceHelper');

const logger = { clear() {}, log() {}, progress() {} };
const app = { require: () => ({}) };

describe('applyToInstance', () => {
	it('inserts samples written with mongo shell helpers', async () => {
		const script = [
			'use shop;',
			'db.createCollection("orders");',
			'db.getCollection("orders").insert({ "orderId": ObjectId("5f1d7a1e2a3b4c5d6e7f8091"), "min": new MinKey(1), "max": MaxKey(1), "code": Code("function () {}"), "bin": BinData(0,"abc"), "ts": Timestamp(1460127718, 1) });',
		].join('\n');

		const error = await new Promise(resolve => {
			applyToInstance({ script, entitiesData: {}, hiddenKeys: [] }, logger, resolve, app);
		});

		assert.ifError(error);
		const [document] = insertedDocuments;
		assert.ok(document.orderId instanceof bson.ObjectId);
		assert.strictEqual(document.orderId.toHexString(), '5f1d7a1e2a3b4c5d6e7f8091');
		assert.ok(document.min instanceof bson.MinKey);
		assert.ok(document.max instanceof bson.MaxKey);
		assert.strictEqual(document.code.code, 'function () {}');
		assert.strictEqual(Buffer.from(document.bin.buffer).toString(), 'abc');
		assert.deepStrictEqual([document.ts.t, document.ts.i], [1460127718, 1]);
	});
});
