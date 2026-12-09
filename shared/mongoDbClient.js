const { MongoClient, MongoCompatibilityError } = require('mongodb');
const mongodbSample = require('mongodb-collection-sample');
const { getError } = require('./getError');

const UNSUPPORTED_SERVER_MESSAGE =
	'This cluster runs a version older than DocumentDB 5.0. Hackolade Studio supports DocumentDB 5.0 and later.';

let sshTunnel = null;
let connection = null;

const getSshConfig = ({ connectionInfo: info }) => {
	return {
		sshTunnelUsername: info.ssh_user || 'ec2-user',
		sshTunnelHostname: info.ssh_host,
		sshTunnelPort: Number(info.ssh_port) || 22,
		sshAuthMethod: info.ssh_method === 'privateKey' ? 'IDENTITY_FILE' : '',
		sshTunnelIdentityFile: info.ssh_key_file,
		sshTunnelPassphrase: info.ssh_key_passphrase,
		host: info.host,
		port: info.port ? Number(info.port) : null,
	};
};

const getSshConnectionSettings = async ({ connectionInfo, sshService }) => {
	const sshConnectionConfig = getSshConfig({ connectionInfo });
	const { options } = await sshService.openTunnel(sshConnectionConfig);
	return {
		...connectionInfo,
		host: options.escapedHostForUrl,
		port: options.port.toString() || '22',
	};
};

const generateConnectionParams = ({ connectionInfo }) => {
	const { host, port, sslType, ssh, certAuthority } = connectionInfo;

	const username = encodeURIComponentRFC3986(connectionInfo.username);
	const password = encodeURIComponentRFC3986(connectionInfo.password);

	const isTrustCustom = sslType === 'TRUST_CUSTOM_CA_SIGNED_CERTIFICATES';

	const baseUrl = `mongodb://${username}:${password}@${host}:${port}/?`;
	const urlParams = new URLSearchParams('retryWrites=false');

	const prepareUrl = () => `${baseUrl}${urlParams.toString()}`;

	if ((isTrustCustom && ssh) || sslType === 'UNVALIDATED_SSL') {
		return {
			url: prepareUrl(),
			options: {
				tls: true,
				tlsAllowInvalidHostnames: true,
				tlsAllowInvalidCertificates: true,
			},
		};
	}

	urlParams.set('replicaSet', 'rs0');
	urlParams.set('readPreference', 'secondaryPreferred');

	if (isTrustCustom) {
		urlParams.set('tls', 'true');
		return {
			url: prepareUrl(),
			options: {
				tlsCAFile: certAuthority,
			},
		};
	} else {
		return {
			url: prepareUrl(),
			options: {},
		};
	}
};

const connect = async (connectionInfo, sshService) => {
	try {
		if (connection) {
			return createConnection({ connection });
		}

		if (connectionInfo.ssh) {
			connectionInfo = await getSshConnectionSettings({ connectionInfo, sshService });
			sshTunnel = true;
		}

		const params = generateConnectionParams({ connectionInfo });

		connection = await connectClient(params);

		return createConnection({ connection });
	} catch (err) {
		const message =
			err.code === 18 ? 'Authentication failed. Please, check connection settings and try again' : err.message;
		throw new Error(message);
	}
};

// Driver 7 refuses servers older than MongoDB 4.4, but only reports it after the 30-second server selection timeout.
const connectClient = async ({ url, options }) => {
	const client = new MongoClient(url, options);
	let onServerChange;
	const unsupportedServer = new Promise((resolve, reject) => {
		onServerChange = ({ newDescription }) => {
			if (newDescription.error instanceof MongoCompatibilityError) {
				reject(new Error(UNSUPPORTED_SERVER_MESSAGE));
			}
		};
		client.on('serverDescriptionChanged', onServerChange);
	});

	try {
		return await Promise.race([client.connect(), unsupportedServer]);
	} catch (error) {
		await client.close();
		throw error;
	} finally {
		client.off('serverDescriptionChanged', onServerChange);
	}
};

const createConnection = ({ connection }) => {
	const getDatabases = async () => {
		const { databases } = await connection.db().admin().listDatabases();
		return databases;
	};

	const getCollections = dbName => connection.db(dbName).listCollections().toArray();

	const getBuildInfo = () => connection.db().admin().buildInfo();

	const getDataStream = (dbName, collectionName, options) => {
		const db = connection.db(dbName);

		if (!options.sort || Object.keys(options.sort).length === 0) {
			return mongodbSample(callbackifyDbInstance(db), collectionName, options);
		}

		const collection = db.collection(collectionName);

		return collection
			.find(options.query, {
				sort: options.sort,
				limit: Number(options.size),
				maxTimeMS: options.maxTimeMS,
			})
			.stream();
	};

	const getRandomDocuments = (dbName, collectionName, { query, sort, limit, maxTimeMS }) => {
		return new Promise((resolve, reject) => {
			const RANDOM_SAMPLING_ERROR_CODE = 28799;
			const INTERRUPTED_OPERATION = 11601;
			let sampledDocs = [];
			const options = {
				size: Number(limit),
				query: query,
				sort: sort,
				maxTimeMS: maxTimeMS || 120000,
			};
			let streamError;

			const streamErrorHandler = err => {
				if (err.code === RANDOM_SAMPLING_ERROR_CODE) {
					err = {
						message:
							'MongoDB Error: $sample stage could not find a non-duplicate document after 100 while using a random cursor. Please try again.',
					};
				}

				if (err.code === INTERRUPTED_OPERATION) {
					const newError = new Error(
						'MongoDB Error: ' +
							err.message +
							'. Please, try to increase query timeout (Options -> Reverse-Engineering) and try again.',
					);
					newError.stack = err.stack;
					err = newError;
				}

				streamError = err;

				reject(getError(err));
			};

			const stream = getDataStream(dbName, collectionName, options);
			stream.on('error', err => {
				streamErrorHandler(err);
			});

			stream.on('data', doc => {
				sampledDocs.push(doc);
			});

			stream.on('end', () => {
				if (streamError) {
					return;
				}

				resolve(sampledDocs);
			});
		});
	};

	const getCount = (dbName, collectionName) =>
		connection.db(dbName).collection(collectionName).estimatedDocumentCount();

	const findOne = (dbName, collectionName, query) => connection.db(dbName).collection(collectionName).findOne(query);

	const hasPermission = async (dbName, collectionName) => {
		try {
			await findOne(dbName, collectionName);

			return true;
		} catch (e) {
			if (e.code === 13) {
				return false;
			}

			throw e;
		}
	};

	const getIndexes = (dbName, collectionName) =>
		connection.db(dbName).collection(collectionName).indexes({ full: true });

	const getCollection = (dbName, collectionName) => {
		const db = connection.db(dbName);
		const collection = db.collection(collectionName);

		return {
			createIndex(fields, options) {
				return collection.createIndex(fields, options);
			},
			insertOne(data) {
				return collection.insertOne(data);
			},
		};
	};

	const createCollection = async (dbName, collectionName) => {
		const COLLECTION_ALREADY_EXISTS_ERROR = 48;
		const db = connection.db(dbName);

		try {
			return await db.createCollection(collectionName);
		} catch (error) {
			if (error.code === COLLECTION_ALREADY_EXISTS_ERROR) {
				return;
			}
			throw error;
		}
	};

	return {
		getDatabases,
		getCollections,
		getBuildInfo,
		getDataStream,
		getCount,
		getRandomDocuments,
		findOne,
		hasPermission,
		getIndexes,
		getCollection,
		createCollection,
	};
};

const close = sshService => {
	if (connection) {
		connection.close();
		connection = null;
	}

	if (sshTunnel) {
		sshTunnel = false;
		sshService.closeConsumer();
	}
};

// mongodb-collection-sample still calls these two methods with callbacks, which the driver no longer accepts.
const callbackifyDbInstance = dbInstance => {
	return Object.assign(Object.create(Object.getPrototypeOf(dbInstance)), dbInstance, {
		admin() {
			const dbAdmin = dbInstance.admin();

			return Object.assign(Object.create(Object.getPrototypeOf(dbAdmin)), dbAdmin, {
				async serverInfo(cb) {
					try {
						cb(null, await dbAdmin.serverInfo());
					} catch (error) {
						cb(error);
					}
				},
			});
		},
		collection(collectionName) {
			const collection = dbInstance.collection(collectionName);

			return Object.assign(Object.create(Object.getPrototypeOf(collection)), collection, {
				async countDocuments(query, options, cb) {
					const callback = typeof options === 'function' ? options : cb;

					try {
						callback(
							null,
							await collection.countDocuments(query, typeof options === 'function' ? {} : options),
						);
					} catch (error) {
						callback(error);
					}
				},
			});
		},
	});
};

const encodeURIComponentRFC3986 = str =>
	encodeURIComponent(str).replace(/[!'()*]/g, c => '%' + c.charCodeAt(0).toString(16));

module.exports = {
	connect,
	close,
};
