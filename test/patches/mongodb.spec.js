const { describe, it } = require('node:test');
const assert = require('node:assert');
const { TopologyDescription } = require('mongodb/lib/sdam/topology_description');
const { ServerDescription } = require('mongodb/lib/sdam/server_description');
const { MongoCredentials } = require('mongodb/lib/cmap/auth/mongo_credentials');

describe('patched mongodb driver', () => {
	it('accepts a DocumentDB 3.6 server (wire version 6)', () => {
		const server = new ServerDescription('docdb:27017', {
			ok: 1,
			isWritablePrimary: true,
			minWireVersion: 0,
			maxWireVersion: 6,
		});
		const topology = new TopologyDescription('Single', new Map([['docdb:27017', server]]));

		assert.strictEqual(topology.compatibilityError, undefined);
	});

	it('signs in with SCRAM-SHA-1 when the server lists no mechanisms', () => {
		const credentials = new MongoCredentials({
			username: 'user',
			password: 'password',
			source: 'admin',
			mechanism: 'DEFAULT',
			mechanismProperties: {},
		});

		assert.strictEqual(credentials.resolveAuthMechanism({ maxWireVersion: 7 }).mechanism, 'SCRAM-SHA-1');
	});
});
