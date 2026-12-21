const test = require('node:test');
const {describe, before, after, beforeEach, afterEach} = test;
const assert = require('assert');
const {pipeline} = require('node:stream');
const http = require('node:http');
const dns = require('node:dns');
const {EventEmitter} = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const nock = require('nock');
const AWS = require('aws-sdk');
const {S3Client} = require('@aws-sdk/client-s3');
const {clearCache, request, retryrequest, imds, download} = require('../index.js');

// --test-timeout would also limit the whole test file on Node.js 20 and 22
const it = (name, fn) => test.it(name, {timeout: 30000}, fn);

let tmpDir;
let tmpFile;
function createTmpDir() {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 's3-getobject-accelerator-'));
  tmpFile = path.join(tmpDir, 'test');
}
function removeTmpDir() {
  fs.rmSync(tmpDir, {recursive: true, force: true});
}

function nockPart(partSize, partNumber, parts, bytes, hostname, optionalDelay, optionalPathPrefix) {
  console.log(`nockPart(${partSize}, ${partNumber}, ${parts}, ${bytes}, ${hostname}, ${optionalDelay}, ${optionalPathPrefix})`);
  const headers = {
    'Content-Length': `${partSize}`,
    'Content-Range': `bytes ${(partNumber-1)*partSize}-${partNumber*partSize-1}/${bytes}`
  };
  if (parts > 1) {
    headers['x-amz-mp-parts-count'] = `${parts}`;
  }
  let path = '';
  if (optionalPathPrefix !== undefined) {
    path += optionalPathPrefix;
  }
  path += '/key';
  const n = nock(`https://${hostname}`, {
    reqheaders: {
      'x-amz-content-sha256': /.*/,
      'x-amz-date': /.*/,
      authorization: /.*/
    }
  })
    .get(path)
    .query({
      versionId: 'version',
      partNumber: `${partNumber}`
    });
  if (optionalDelay !== undefined) {
    n.delay(optionalDelay);
  }
  n.reply(206, Buffer.alloc(partSize), headers);
  return n;
}

function nockRange(startByte, endByte, bytes, hostname, optionalDelay, optionalPathPrefix) {
  console.log(`nockRange(${startByte}, ${endByte}, ${bytes}, ${hostname}, ${optionalDelay}, ${optionalPathPrefix})`);
  const size = Math.min(endByte-startByte+1, bytes);
  let path = '';
  if (optionalPathPrefix !== undefined) {
    path += optionalPathPrefix;
  }
  path += '/key';
  const n = nock(`https://${hostname}`, {
    reqheaders: {
      range: `bytes=${startByte}-${endByte}`,
      'x-amz-content-sha256': /.*/,
      'x-amz-date': /.*/,
      authorization: /.*/
    }
  })
    .get(path)
    .query({
      versionId: 'version'
    });
  if (optionalDelay !== undefined) {
    n.delay(optionalDelay);
  }
  n.reply(206, Buffer.alloc(size), {
    'Content-Length': `${size}`,
    'Content-Range': `bytes ${startByte}-${endByte}/${bytes}`
  });
  return n;
}

function nockImds() {
  const responseBodyToken = 'TOKEN';
  const responseBodyDocument = JSON.stringify({region: 'eu-west-1'});
  const responseBodyRole = 'ROLE\n';
  const responseBodyCredentials = JSON.stringify({
    accessKeyId: 'AWS_ACCESS_KEY_ID',
    secretAccessKey: 'AWS_SECRET_ACCESS_KEY',
    sessionToken: 'AWS_SESSION_TOKEN'
  });
  nock('http://169.254.169.254', {
    reqheaders: {
      'X-aws-ec2-metadata-token-ttl-seconds': '600'
    }
  })
    .put('/latest/api/token')
    .reply(200, responseBodyToken, {'content-length': Buffer.byteLength(responseBodyToken, 'utf8')});
  nock('http://169.254.169.254', {
    reqheaders: {
      'X-aws-ec2-metadata-token': responseBodyToken
    }
  })
    .get('/latest/dynamic/instance-identity/document')
    .reply(200, responseBodyDocument, {'content-length': Buffer.byteLength(responseBodyDocument, 'utf8')})
    .get('/latest/meta-data/iam/security-credentials/')
    .reply(200, responseBodyRole, {'content-length': Buffer.byteLength(responseBodyRole, 'utf8')})
    .get('/latest/meta-data/iam/security-credentials/ROLE')
    .reply(200, responseBodyCredentials, {'content-length': Buffer.byteLength(responseBodyCredentials, 'utf8')});
}

describe('index', () => {
  describe('real ', () => {
    it('dns cache', (t, done) => {
      request(http, {
        hostname: 's3.eu-west-1.amazonaws.com',
        method: 'GET',
        path: '/'
      }, null, {}, {}, (err1, res1) => {
        if (err1) {
          done(err1);
        } else {
          assert.deepStrictEqual(res1.statusCode, 307);
          request(http, {
            hostname: 's3.eu-west-1.amazonaws.com',
            method: 'GET',
            path: '/'
          }, null, {}, {}, (err2, res2) => {
            if (err2) {
              done(err2);
            } else {
              assert.deepStrictEqual(res2.statusCode, 307);
              done();
            }
          });
        }
      });
    });
    it('dns miss', (t, done) => {
      request(http, {
        hostname: 's3.eu-west-x.amazonaws.com',
        method: 'GET',
        path: '/'
      }, null, {}, {}, (err) => {
        if (err) {
          assert.deepStrictEqual(err.code, 'ENOTFOUND');
          done();
        } else {
          done(new Error('fail'));
        }
      });
    });
  });
  describe('lookup', () => {
    const resolve4 = dns.Resolver.prototype.resolve4;
    const resolve6 = dns.Resolver.prototype.resolve6;
    const defaultResultOrder = dns.getDefaultResultOrder();
    let queries;
    function stub(fn, family, errOrRecords) {
      dns.Resolver.prototype[fn] = function (hostname, options, cb) {
        assert.deepStrictEqual(options, {ttl: true});
        queries.push(`${family}:${hostname}`);
        setImmediate(() => {
          if (Array.isArray(errOrRecords)) {
            cb(null, errOrRecords.map(address => ({address, ttl: 60})));
          } else {
            const err = new Error(errOrRecords);
            err.code = errOrRecords;
            cb(err);
          }
        });
      };
    }
    function getLookup(requestOptions = {}, emitter) { // request() passes the lookup function to the node module
      let lookup;
      const nodemodule = {
        request: (options) => {
          lookup = options.lookup;
          const req = new EventEmitter();
          req.end = () => {};
          return req;
        }
      };
      request(nodemodule, {hostname: 'example.com', ...requestOptions}, null, {}, {emitter}, () => {});
      return lookup;
    }
    beforeEach(() => {
      clearCache();
      queries = [];
    });
    afterEach(() => {
      dns.Resolver.prototype.resolve4 = resolve4;
      dns.Resolver.prototype.resolve6 = resolve6;
      dns.setDefaultResultOrder(defaultResultOrder);
    });
    it('all: both families, IPv6 first if order is verbatim', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      dns.setDefaultResultOrder('verbatim');
      getLookup()('example.com', {all: true}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '2001:db8::1', family: 6}, {address: '192.0.2.1', family: 4}]);
        assert.deepStrictEqual(queries, ['4:example.com', '6:example.com']);
        done();
      });
    });
    it('all: family 0', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      getLookup()('example.com', {all: true, family: 0, order: 'ipv6first'}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '2001:db8::1', family: 6}, {address: '192.0.2.1', family: 4}]);
        done();
      });
    });
    it('all: order option ipv4first', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      dns.setDefaultResultOrder('ipv6first');
      getLookup()('example.com', {all: true, order: 'ipv4first'}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '192.0.2.1', family: 4}, {address: '2001:db8::1', family: 6}]);
        done();
      });
    });
    it('all: default result order ipv4first', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      dns.setDefaultResultOrder('ipv4first');
      getLookup()('example.com', {all: true}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '192.0.2.1', family: 4}, {address: '2001:db8::1', family: 6}]);
        done();
      });
    });
    it('all: default result order ipv6first', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      dns.setDefaultResultOrder('ipv6first');
      getLookup()('example.com', {all: true}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '2001:db8::1', family: 6}, {address: '192.0.2.1', family: 4}]);
        done();
      });
    });
    it('not all: first address by order', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      getLookup()('example.com', {order: 'ipv4first'}, (err, address, family) => {
        assert.ifError(err);
        assert.deepStrictEqual(address, '192.0.2.1');
        assert.deepStrictEqual(family, 4);
        done();
      });
    });
    it('without options', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, 'ENODATA');
      getLookup()('example.com', (err, address, family) => {
        assert.ifError(err);
        assert.deepStrictEqual(address, '192.0.2.1');
        assert.deepStrictEqual(family, 4);
        done();
      });
    });
    it('no AAAA records: IPv4 only', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, 'ENODATA');
      getLookup()('example.com', {all: true}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '192.0.2.1', family: 4}]);
        done();
      });
    });
    it('no A records: IPv6 only', (t, done) => {
      stub('resolve4', 4, 'ENOTFOUND');
      stub('resolve6', 6, ['2001:db8::1']);
      getLookup()('example.com', {all: true}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '2001:db8::1', family: 6}]);
        done();
      });
    });
    it('no records at all', (t, done) => {
      stub('resolve4', 4, 'ENOTFOUND');
      stub('resolve6', 6, 'ENOTFOUND');
      getLookup()('example.com', {all: true}, (err) => {
        assert.deepStrictEqual(err.code, 'ENOTFOUND');
        done();
      });
    });
    it('one family fails with another error', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, 'ESERVFAIL');
      getLookup()('example.com', {all: true}, (err) => {
        assert.deepStrictEqual(err.code, 'ESERVFAIL');
        done();
      });
    });
    it('family 4', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      getLookup()('example.com', {all: true, family: 4}, (err, addresses) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses, [{address: '192.0.2.1', family: 4}]);
        assert.deepStrictEqual(queries, ['4:example.com']);
        done();
      });
    });
    it('family 6', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, ['2001:db8::1']);
      getLookup()('example.com', 6, (err, address, family) => {
        assert.ifError(err);
        assert.deepStrictEqual(address, '2001:db8::1');
        assert.deepStrictEqual(family, 6);
        assert.deepStrictEqual(queries, ['6:example.com']);
        done();
      });
    });
    it('family 6 without AAAA records', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, 'ENODATA');
      getLookup()('example.com', {all: true, family: 6}, (err) => {
        assert.deepStrictEqual(err.code, 'ENODATA');
        done();
      });
    });
    it('unsupported family', (t, done) => {
      getLookup()('example.com', {family: 5}, (err) => {
        assert.deepStrictEqual(err.message, 'unsupported family: 5');
        done();
      });
    });
    it('rotates addresses per family and caches missing records', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1', '192.0.2.2']);
      stub('resolve6', 6, ['2001:db8::1', '2001:db8::2']);
      const emitter = new EventEmitter();
      const resolved = [];
      emitter.on('request:name-resolved', ({family, address, cached}) => resolved.push({family, address, cached}));
      const lookup = getLookup({}, emitter);
      lookup('example.com', {all: true, order: 'ipv4first'}, (err, addresses1) => {
        assert.ifError(err);
        assert.deepStrictEqual(addresses1, [{address: '192.0.2.1', family: 4}, {address: '2001:db8::1', family: 6}]);
        lookup('example.com', {all: true, order: 'ipv4first'}, (err, addresses2) => {
          assert.ifError(err);
          assert.deepStrictEqual(addresses2, [{address: '192.0.2.2', family: 4}, {address: '2001:db8::2', family: 6}]);
          assert.deepStrictEqual(queries, ['4:example.com', '6:example.com']);
          assert.deepStrictEqual(resolved, [
            {family: 4, address: '192.0.2.1', cached: false},
            {family: 6, address: '2001:db8::1', cached: false},
            {family: 4, address: '192.0.2.2', cached: true},
            {family: 6, address: '2001:db8::2', cached: true}
          ]);
          done();
        });
      });
    });
    it('does not query a family without records again', (t, done) => {
      stub('resolve4', 4, ['192.0.2.1']);
      stub('resolve6', 6, 'ENODATA');
      const lookup = getLookup();
      lookup('example.com', {all: true}, (err) => {
        assert.ifError(err);
        lookup('example.com', {all: true}, (err, addresses) => {
          assert.ifError(err);
          assert.deepStrictEqual(addresses, [{address: '192.0.2.1', family: 4}]);
          assert.deepStrictEqual(queries, ['4:example.com', '6:example.com', '4:example.com']);
          done();
        });
      });
    });
  });
  describe('request', () => {
    before(() => {
      nock.disableNetConnect();
    });
    after(() => {
      nock.enableNetConnect();
    });
    afterEach(() => {
    });
    it('with content-length = 0', (t, done) => {
      nock('http://localhost')
        .get('/test')
        .reply(200, '', {'Content-Type': 'application/text', 'Content-Length': '0'});
      request(http, {
        hostname: 'localhost',
        method: 'GET',
        path: '/test'
      }, null, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.deepStrictEqual(body.toString('utf8'), '');
          done();
        }
      });
    });
    it('with content-length > 0', (t, done) => {
      nock('http://localhost')
        .get('/test')
        .reply(200, 'Hello world!', {'Content-Type': 'application/text', 'Content-Length': '12'});
      request(http, {
        hostname: 'localhost',
        method: 'GET',
        path: '/test'
      }, null, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.deepStrictEqual(body.toString('utf8'), 'Hello world!');
          done();
        }
      });
    });
    //it('with content-length < than real response body', (t, done) => { // not testable in nock v14 anymore, triggers Parse Error: Expected HTTP/
    //  nock('http://localhost')
    //    .get('/test')
    //    .reply(200, 'Hello world!', {'Content-Type': 'application/text', 'Content-Length': '11'});
    //  request(http, {
    //    hostname: 'localhost',
    //    method: 'GET',
    //    path: '/test'
    //  }, null, {}, {}, (err, res, body) => {
    //    if (err) {
    //      done(err);
    //    } else {
    //      assert.deepStrictEqual(body.toString('utf8'), 'Hello world');
    //      done();
    //    }
    //  });
    //});
    it('without content-length', (t, done) => {
      nock('http://localhost')
        .get('/test')
        .reply(200, 'Hello world!', {'Content-Type': 'application/text'});
      request(http, {
        hostname: 'localhost',
        method: 'GET',
        path: '/test'
      }, null, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.deepStrictEqual(body.toString('utf8'), 'Hello world!');
          done();
        }
      });
    });
    it('without response body', (t, done) => {
      nock('http://localhost')
        .get('/test')
        .reply(204);
      request(http, {
        hostname: 'localhost',
        method: 'GET',
        path: '/test'
      }, null, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.deepStrictEqual(body.toString('utf8'), '');
          done();
        }
      });
    });
    describe('timeout', () => {
      it('request', (t, done) => {
        nock('http://localhost')
          .post('/api')
          .delay(200)
          .reply(204);

        request(http, {
          hostname: 'localhost',
          method: 'POST',
          path: '/api'
        }, Buffer.alloc(10), {requestTimeoutInMilliseconds: 100, connectionTimeoutInMilliseconds: 0, readTimeoutInMilliseconds: 0, dataTimeoutInMilliseconds: 0, writeTimeoutInMilliseconds: 0}, {}, (err) => {
          if (err) {
            assert.ok(nock.isDone());
            assert.deepStrictEqual(err.name, 'RequestTimeoutError');
            done();
          } else {
            done(new Error('must error'));
          }
        });
      });
      it('connection', (t, done) => {
        nock('http://localhost')
          .post('/api')
          .delayConnection(200)
          .reply(204);

        request(http, {
          hostname: 'localhost',
          method: 'POST',
          path: '/api'
        }, Buffer.alloc(10), {requestTimeoutInMilliseconds: 0, connectionTimeoutInMilliseconds: 100, readTimeoutInMilliseconds: 0, dataTimeoutInMilliseconds: 0, writeTimeoutInMilliseconds: 0}, {}, (err) => {
          if (err) {
            assert.ok(nock.isDone());
            assert.deepStrictEqual(err.name, 'ConnectionTimeoutError');
            done();
          } else {
            done(new Error('must error'));
          }
        });
      });
      //it('read', (t, done) => { // not testable in nock v14 anymore, the delay is added to the response, not the response body
      //  nock('http://localhost')
      //    .get('/test')
      //    .delayBody(200)
      //    .reply(200, 'Hello world!', {'Content-Type': 'application/text', 'Content-Length': '12'});
      //  request(http, {
      //    hostname: 'localhost',
      //    method: 'GET',
      //    path: '/test'
      //  }, null, {requestTimeoutInMilliseconds: 0, connectionTimeoutInMilliseconds: 0, readTimeoutInMilliseconds: 100, dataTimeoutInMilliseconds: 0, writeTimeoutInMilliseconds: 0}, {}, (err) => {
      //    if (err) {
      //      assert.ok(nock.isDone());
      //      assert.deepStrictEqual(err.name, 'ReadTimeoutError');
      //      done();
      //    } else {
      //      done(new Error('must error'));
      //    }
      //  });
      //});
      //it('data', (t, done) => { // not testable in nock v14 anymore, the delay is added to the response, not the response body
      //  nock('http://localhost')
      //    .get('/test')
      //    .delayBody(200)
      //    .reply(200, 'Hello world!', {'Content-Type': 'application/text', 'Content-Length': '12'});
      //  request(http, {
      //    hostname: 'localhost',
      //    method: 'GET',
      //    path: '/test'
      //  }, null, {requestTimeoutInMilliseconds: 0, connectionTimeoutInMilliseconds: 0, readTimeoutInMilliseconds: 0, dataTimeoutInMilliseconds: 100, writeTimeoutInMilliseconds: 0}, {}, (err) => {
      //    if (err) {
      //      assert.ok(nock.isDone());
      //      assert.deepStrictEqual(err.name, 'DataTimeoutError');
      //      done();
      //    } else {
      //      done(new Error('must error'));
      //    }
      //  });
      //});
      // it('write', () => {}); // not testable with nock
    });
  });
  describe('retryrequest', () => {
    before(() => {
      nock.disableNetConnect();
    });
    after(() => {
      nock.enableNetConnect();
    });
    afterEach(() => {
      nock.cleanAll();
      clearCache();
    });
    it('body', (t, done) => {
      const responseBody = 'test';
      nock('http://localhost')
        .post('/api')
        .reply(200, responseBody, {'content-length': Buffer.byteLength(responseBody, 'utf8')});

      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3}, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(res.statusCode, 200);
          assert.deepStrictEqual(body.length, 4);
          done();
        }
      });
    });
    it('no body', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .reply(204);

      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3}, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(res.statusCode, 204);
          assert.deepStrictEqual(body.length, 0);
          done();
        }
      });
    });
    it('retry recover', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .times(2)
        .reply(429)
        .post('/api')
        .reply(204);

      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3}, {}, {}, (err, res, body) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(res.statusCode, 204);
          assert.deepStrictEqual(body.length, 0);
          done();
        }
      });
    });
    it('retry fail', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .times(3)
        .reply(429);

      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3}, {}, {}, (err) => {
        if (err) {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(err.message, 'status code: 429');
          done();
        } else {
          done(new Error('must error'));
        }
      });
    });
    it('retry honors Retry-After header', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .reply(429, '', {'Retry-After': '1'})
        .post('/api')
        .reply(204);

      const start = Date.now();
      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3}, {}, {}, (err, res) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(res.statusCode, 204);
          assert.ok(Date.now() - start >= 1000);
          done();
        }
      });
    });
    it('retry caps Retry-After header at maxRetryDelayInSeconds', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .reply(429, '', {'Retry-After': '10'})
        .post('/api')
        .reply(204);

      const start = Date.now();
      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3, maxRetryDelayInSeconds: 1}, {}, {}, (err, res) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(res.statusCode, 204);
          const elapsed = Date.now() - start;
          assert.ok(elapsed >= 1000 && elapsed < 10000);
          done();
        }
      });
    });
    it('retry ignores HTTP-date Retry-After header', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .reply(429, '', {'Retry-After': 'Wed, 08 Jul 2026 07:28:00 GMT'})
        .post('/api')
        .reply(204);

      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3, maxRetryDelayInSeconds: 1}, {}, {}, (err, res) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(res.statusCode, 204);
          done();
        }
      });
    });
    it('retry fail exposes statusCode, headers, and body', (t, done) => {
      nock('http://localhost')
        .post('/api')
        .times(3)
        .reply(429, 'rate limited', {'Retry-After': '1', 'content-type': 'text/plain'});

      retryrequest(http, {
        hostname: 'localhost',
        method: 'POST',
        path: '/api'
      }, Buffer.alloc(10), {maxAttempts: 3}, {}, {}, (err) => {
        if (err) {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(err.statusCode, 429);
          assert.deepStrictEqual(err.headers['retry-after'], '1');
          assert.deepStrictEqual(err.body.toString('utf8'), 'rate limited');
          done();
        } else {
          done(new Error('must error'));
        }
      });
    });
    describe('timeout', () => {
      it('connection', (t, done) => {
        nock('http://localhost')
          .post('/api')
          .times(3)
          .delayConnection(200)
          .reply(204);

        retryrequest(http, {
          hostname: 'localhost',
          method: 'POST',
          path: '/api'
        }, Buffer.alloc(10), {maxAttempts: 3}, {connectionTimeoutInMilliseconds: 100}, {}, (err) => {
          if (err) {
            assert.ok(nock.isDone());
            assert.deepStrictEqual(err.name, 'ConnectionTimeoutError');
            done();
          } else {
            done(new Error('must error'));
          }
        });
      });
      //it('data', (t, done) => { // not testable in nock v14 anymore, the delay is added to the response, not the response body
      //  nock('http://localhost')
      //    .post('/api')
      //    .times(3)
      //    .delayBody(200)
      //    .reply(204);
      //  retryrequest(http, {
      //    hostname: 'localhost',
      //    method: 'POST',
      //    path: '/api'
      //  }, Buffer.alloc(10), {maxAttempts: 3}, {dataTimeoutInMilliseconds: 100}, {}, (err) => {
      //    if (err) {
      //      assert.ok(nock.isDone());
      //      assert.deepStrictEqual(err.name, 'DataTimeoutError');
      //      done();
      //    } else {
      //      done(new Error('must error'));
      //    }
      //  });
      //});
    });
  });
  describe('imds', () => {
    before(() => {
      nock.disableNetConnect();
    });
    after(() => {
      nock.enableNetConnect();
    });
    afterEach(() => {
      nock.cleanAll();
      clearCache();
    });
    it('happy', (t, done) => {
      const responseBodyToken = 'TOKEN';
      const responseBodyInstanceId = 'i-123456';
      nock('http://169.254.169.254', {
        reqheaders: {
          'X-aws-ec2-metadata-token-ttl-seconds': '600'
        }
      })
        .put('/latest/api/token')
        .reply(200, responseBodyToken, {'content-length': Buffer.byteLength(responseBodyToken, 'utf8')});
      nock('http://169.254.169.254', {
        reqheaders: {
          'X-aws-ec2-metadata-token': responseBodyToken
        }
      })
        .get('/latest/meta-data/instance-id')
        .reply(200, responseBodyInstanceId, {'content-length': Buffer.byteLength(responseBodyInstanceId, 'utf8')});

      imds('/latest/meta-data/instance-id', 100, (err, instanceId) => {
        if (err) {
          done(err);
        } else {
          assert.ok(nock.isDone());
          assert.deepStrictEqual(instanceId, responseBodyInstanceId);
          done();
        }
      });
    });
  });
  describe('download', () => {
    describe('credentials via environment variables', () => {
      before(() => {
        nock.disableNetConnect();
        process.env.AWS_REGION = 'eu-west-1';
        process.env.AWS_ACCESS_KEY_ID = 'AWS_ACCESS_KEY_ID';
        process.env.AWS_SECRET_ACCESS_KEY = 'AWS_SECRET_ACCESS_KEY';
      });
      after(() => {
        nock.enableNetConnect();
        delete process.env.AWS_REGION;
        delete process.env.AWS_ACCESS_KEY_ID;
        delete process.env.AWS_SECRET_ACCESS_KEY;
      });
      beforeEach(createTmpDir);
      afterEach(() => {
        removeTmpDir();
        nock.cleanAll();
        clearCache();
      });
      describe('readStream', () => {
        describe('without partSizeInMegabytes', () => {
          describe('one part', () => {
            describe('error', () => {
              it('NoSuchBucket', (t, done) => {
                nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                  reqheaders: {
                    'x-amz-content-sha256': /.*/,
                    'x-amz-date': /.*/,
                    authorization: /.*/
                  }
                })
                  .get('/key')
                  .query({
                    versionId: 'version',
                    partNumber: '1'
                  })
                  .reply(404, '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message><BucketName>bucketav-clean-files2</BucketName><RequestId>QRN2ST0SDNGGGMCD</RequestId><HostId>JiyCd7RRDjasxosfjcsggJiZm6ukcqJLb/wQ7n0K07BzKkJ8qhfIu/wfCNyroNCx/ET8TOjm0Rg=</HostId></Error>', {'x-amz-request-id': 'QRN2ST0SDNGGGMCD', 'x-amz-id-2': 'JiyCd7RRDjasxosfjcsggJiZm6ukcqJLb/wQ7n0K07BzKkJ8qhfIu/wfCNyroNCx/ET8TOjm0Rg=', 'Content-Type': 'application/xml', 'Transfer-Encoding': 'chunked', 'Date': 'Wed, 05 Apr 2023 07:06:23 GMT', 'Server': 'AmazonS3'});
                pipeline(
                  download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                  fs.createWriteStream(tmpFile),
                  (err) => {
                    if (err) {
                      assert.ok(nock.isDone());
                      assert.deepStrictEqual(err.code, 'NoSuchBucket');
                      assert.deepStrictEqual(err.message, 'NoSuchBucket: The specified bucket does not exist');
                      done();
                    } else {
                      done(new Error('must error'));
                    }
                  }
                );
              });
              it('NoSuchKey', (t, done) => {
                nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                  reqheaders: {
                    'x-amz-content-sha256': /.*/,
                    'x-amz-date': /.*/,
                    authorization: /.*/
                  }
                })
                  .get('/key')
                  .query({
                    versionId: 'version',
                    partNumber: '1'
                  })
                  .reply(404, '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Key>2GB.bin</Key><RequestId>S5XB48D3GN8PFEHB</RequestId><HostId>Xse1YNlihaJ+G5oViGxs1m1ec4OnKJoIRxB45ha2yByUPEF38+Z/3bOfHPGCdMBFmFQxmgDXVfY=</HostId></Error>', {'x-amz-request-id': 'S5XB48D3GN8PFEHB', 'x-amz-id-2': 'Xse1YNlihaJ+G5oViGxs1m1ec4OnKJoIRxB45ha2yByUPEF38+Z/3bOfHPGCdMBFmFQxmgDXVfY=', 'Content-Type': 'application/xml', 'Transfer-Encoding': 'chunked', 'Date': 'Wed, 05 Apr 2023 07:13:52 GMT', 'Server': 'AmazonS3'});
                pipeline(
                  download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                  fs.createWriteStream(tmpFile),
                  (err) => {
                    if (err) {
                      assert.ok(nock.isDone());
                      assert.deepStrictEqual(err.code, 'NoSuchKey');
                      assert.deepStrictEqual(err.message, 'NoSuchKey: The specified key does not exist.');
                      done();
                    } else {
                      done(new Error('must error'));
                    }
                  }
                );
              });
              it('AccessDenied', (t, done) => {
                nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                  reqheaders: {
                    'x-amz-content-sha256': /.*/,
                    'x-amz-date': /.*/,
                    authorization: /.*/
                  }
                })
                  .get('/key')
                  .query({
                    versionId: 'version',
                    partNumber: '1'
                  })
                  .reply(403, '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code><Message>Access Denied</Message><RequestId>KJBCKTP2T7C9E4S4</RequestId><HostId>oQvFUmi5gAQc3cj/go4bUeYfuSy9uDgcStq8a21HeXGM1Wc9+PbeK/05zFbCTDSpQS3GLVs1cHh+T8SCG5cl6Q==</HostId></Error>', {'x-amz-request-id': 'KJBCKTP2T7C9E4S4', 'x-amz-id-2': 'oQvFUmi5gAQc3cj/go4bUeYfuSy9uDgcStq8a21HeXGM1Wc9+PbeK/05zFbCTDSpQS3GLVs1cHh+T8SCG5cl6Q==', 'Content-Type': 'application/xml', 'Transfer-Encoding': 'chunked', 'Date': 'Wed, 05 Apr 2023 07:14:57 GMT', 'Server': 'AmazonS3'});
                pipeline(
                  download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                  fs.createWriteStream(tmpFile),
                  (err) => {
                    if (err) {
                      assert.ok(nock.isDone());
                      assert.deepStrictEqual(err.code, 'AccessDenied');
                      assert.deepStrictEqual(err.message, 'AccessDenied: Access Denied');
                      done();
                    } else {
                      done(new Error('must error'));
                    }
                  }
                );
              });
              it('PermanentRedirect', (t, done) => {
                const bytes = 1000000;
                nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                  reqheaders: {
                    'x-amz-content-sha256': /.*/,
                    'x-amz-date': /.*/,
                    authorization: /.*/
                  }
                })
                  .get('/key')
                  .query({
                    versionId: 'version',
                    partNumber: '1'
                  })
                  .reply(301, '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>PermanentRedirect</Code><Message>The bucket you are attempting to access must be addressed using the specified endpoint. Please send all future requests to this endpoint.</Message><Endpoint>bucket.s3.eu-central-1.amazonaws.com</Endpoint><Bucket>bucket</Bucket><RequestId>S5XB48D3GN8PFEHB</RequestId><HostId>Xse1YNlihaJ+G5oViGxs1m1ec4OnKJoIRxB45ha2yByUPEF38+Z/3bOfHPGCdMBFmFQxmgDXVfY=</HostId></Error>', {'x-amz-request-id': 'S5XB48D3GN8PFEHB', 'x-amz-id-2': 'Xse1YNlihaJ+G5oViGxs1m1ec4OnKJoIRxB45ha2yByUPEF38+Z/3bOfHPGCdMBFmFQxmgDXVfY=', 'Content-Type': 'application/xml', 'Transfer-Encoding': 'chunked', 'Date': 'Wed, 05 Apr 2023 07:13:52 GMT', 'Server': 'AmazonS3'});
                nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-central-1.amazonaws.com');
                pipeline(
                  download({bucket: 'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                  fs.createWriteStream(tmpFile),
                  (err) => {
                    if (err) {
                      done(err);
                    } else {
                      assert.ok(nock.isDone());
                      const {size} = fs.statSync(tmpFile);
                      assert.deepStrictEqual(size, bytes);
                      done();
                    }
                  }
                );
              });
              it('PermanentRedirect with dualstack', (t, done) => {
                const bytes = 1000000;
                nock('https://bucket.s3.dualstack.eu-west-1.amazonaws.com', {
                  reqheaders: {
                    'x-amz-content-sha256': /.*/,
                    'x-amz-date': /.*/,
                    authorization: /.*/
                  }
                })
                  .get('/key')
                  .query({
                    versionId: 'version',
                    partNumber: '1'
                  })
                  .reply(301, '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>PermanentRedirect</Code><Message>The bucket you are attempting to access must be addressed using the specified endpoint. Please send all future requests to this endpoint.</Message><Endpoint>bucket.s3.eu-central-1.amazonaws.com</Endpoint><Bucket>bucket</Bucket><RequestId>S5XB48D3GN8PFEHB</RequestId><HostId>Xse1YNlihaJ+G5oViGxs1m1ec4OnKJoIRxB45ha2yByUPEF38+Z/3bOfHPGCdMBFmFQxmgDXVfY=</HostId></Error>', {'x-amz-request-id': 'S5XB48D3GN8PFEHB', 'x-amz-id-2': 'Xse1YNlihaJ+G5oViGxs1m1ec4OnKJoIRxB45ha2yByUPEF38+Z/3bOfHPGCdMBFmFQxmgDXVfY=', 'Content-Type': 'application/xml', 'Transfer-Encoding': 'chunked', 'Date': 'Wed, 05 Apr 2023 07:13:52 GMT', 'Server': 'AmazonS3'});
                nockPart(1000000, 1, 1, bytes, 'bucket.s3.dualstack.eu-central-1.amazonaws.com');
                pipeline(
                  download({bucket: 'bucket', key: 'key', version: 'version'}, {concurrency: 4, dualstack: true}).readStream(),
                  fs.createWriteStream(tmpFile),
                  (err) => {
                    if (err) {
                      done(err);
                    } else {
                      assert.ok(nock.isDone());
                      const {size} = fs.statSync(tmpFile);
                      assert.deepStrictEqual(size, bytes);
                      done();
                    }
                  }
                );
              });
              it('download error', (t, done) => {
                nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                  reqheaders: {
                    'x-amz-content-sha256': /.*/,
                    'x-amz-date': /.*/,
                    authorization: /.*/
                  }
                })
                  .get('/key')
                  .query({
                    versionId: 'version',
                    partNumber: '1'
                  })
                  .reply(403);
                pipeline(
                  download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                  fs.createWriteStream(tmpFile),
                  (err) => {
                    if (err) {
                      assert.ok(nock.isDone());
                      assert.deepStrictEqual(err.statusCode, 403);
                      assert.deepStrictEqual(err.message, 'unexpected S3 response (403, undefined)');
                      done();
                    } else {
                      done(new Error('must error'));
                    }
                  }
                );
              });
            });
            it('empty file', (t, done) => {
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version',
                  partNumber: '1'
                })
                .reply(206, Buffer.alloc(0), {
                  'Content-Length': '0',
                  'Content-Type': 'text/plain'
                });
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, 0);
                    done();
                  }
                }
              );
            });
            it('happy', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('endpointHostname', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 's3endpoint.com', undefined, '/bucket');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4, endpointHostname: 's3endpoint.com'}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('dualstack', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 'bucket.s3.dualstack.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4, dualstack: true}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('dualstack with region', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 'bucket.s3.dualstack.us-west-2.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4, dualstack: true, region: 'us-west-2'}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('dualstack path style fallback when bucket contains dot', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 's3.dualstack.eu-west-1.amazonaws.com', undefined, '/bucket.com');
              pipeline(
                download({bucket:'bucket.com', key: 'key', version: 'version'}, {concurrency: 4, dualstack: true}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('dualstack with endpointHostname', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 's3endpoint.com', undefined, '/bucket');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4, dualstack: true, endpointHostname: 's3endpoint.com'}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('invalid dualstack', () => {
              assert.throws(() => download({bucket:'bucket', key: 'key'}, {concurrency: 4, dualstack: 'true'}), /invalid dualstack/);
            });
            it('region', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 'bucket.s3.us-west-2.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4, region: 'us-west-2'}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('path style fallback when bucket contains document', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 's3.eu-west-1.amazonaws.com', undefined, '/bucket.com');
              pipeline(
                download({bucket: 'bucket.com', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('abort', (t, done) => {
              const bytes = 1000000;
              nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
              setTimeout(() => {
                d.abort();
              }, 100);
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.message, 'aborted');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
          });
          describe('multiple parts', () => {
            it('download error', (t, done) => {
              const bytes = 17000000;
              nockPart(8000000, 1, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version',
                  partNumber: '2'
                })
                .reply(403);
              nockPart(1000000, 3, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.statusCode, 403);
                    assert.deepStrictEqual(err.message, 'unexpected S3 response (403, undefined)');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
            it('abort', (t, done) => {
              const bytes = 17000000;
              nockPart(8000000, 1, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockPart(8000000, 2, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              nockPart(1000000, 3, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 300);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
              setTimeout(() => {
                d.abort(new Error('TEST'));
              }, 150);
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.message, 'TEST');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
            it('number of parts < concurrency', (t, done) => {
              const bytes = 17000000;
              nockPart(8000000, 1, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockPart(8000000, 2, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockPart(1000000, 3, 3, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
              let length;
              let active = 0;
              let activeMax = 0;
              const downloadingPartNos = [];
              const downloadedPartNos = [];
              const donePartNos = [];
              d.on('object:downloading', ({lengthInBytes}) => {
                length = lengthInBytes;
              });
              d.on('part:downloading', ({partNo}) => {
                active++;
                activeMax = Math.max(activeMax, active);
                downloadingPartNos.push(partNo);
              });
              d.on('part:downloaded', ({partNo}) => {
                downloadedPartNos.push(partNo);
              });
              d.on('part:done', ({partNo}) => {
                active--;
                donePartNos.push(partNo);
              });
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(length, bytes);
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    assert.deepStrictEqual(active, 0);
                    assert.deepStrictEqual(activeMax, 2);
                    assert.deepStrictEqual([1, 2, 3], downloadingPartNos);
                    assert.deepStrictEqual([1, 2, 3], downloadedPartNos);
                    assert.deepStrictEqual([1, 2, 3], donePartNos);
                    done();
                  }
                }
              );
            });
            it('number of parts = concurrency', (t, done) => {
              const bytes = 33000000;
              nockPart(8000000, 1, 5, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockPart(8000000, 2, 5, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              nockPart(8000000, 3, 5, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 400);
              nockPart(8000000, 4, 5, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockPart(1000000, 5, 5, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 300);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
              let active = 0;
              let activeMax = 0;
              const downloadingPartNos = [];
              const downloadedPartNos = [];
              const donePartNos = [];
              d.on('part:downloading', ({partNo}) => {
                active++;
                activeMax = Math.max(activeMax, active);
                downloadingPartNos.push(partNo);
              });
              d.on('part:downloaded', ({partNo}) => {
                downloadedPartNos.push(partNo);
              });
              d.on('part:done', ({partNo}) => {
                active--;
                donePartNos.push(partNo);
              });
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    assert.deepStrictEqual(active, 0);
                    assert.deepStrictEqual(activeMax, 4);
                    assert.deepStrictEqual([1, 2, 3, 4, 5], downloadingPartNos);
                    assert.deepStrictEqual([1, 4, 2, 5, 3], downloadedPartNos);
                    assert.deepStrictEqual([1, 2, 3, 4, 5], donePartNos);
                    done();
                  }
                }
              );
            });
            it('number of parts > concurrency', (t, done) => {
              const bytes = 41000000;
              nockPart(8000000, 1, 6, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockPart(8000000, 2, 6, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 500);
              nockPart(8000000, 3, 6, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 400);
              nockPart(8000000, 4, 6, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              nockPart(8000000, 5, 6, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 300);
              nockPart(1000000, 6, 6, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
              let active = 0;
              let activeMax = 0;
              const downloadingPartNos = [];
              const downloadedPartNos = [];
              const donePartNos = [];
              d.on('part:downloading', ({partNo}) => {
                active++;
                activeMax = Math.max(activeMax, active);
                downloadingPartNos.push(partNo);
              });
              d.on('part:downloaded', ({partNo}) => {
                downloadedPartNos.push(partNo);
              });
              d.on('part:done', ({partNo}) => {
                active--;
                donePartNos.push(partNo);
              });
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    assert.deepStrictEqual(active, 0);
                    assert.deepStrictEqual(activeMax, 4);
                    assert.deepStrictEqual([1, 2, 3, 4, 5, 6], downloadingPartNos);
                    assert.deepStrictEqual([1, 4, 5, 3, 2, 6], downloadedPartNos);
                    assert.deepStrictEqual([1, 2, 3, 4, 5, 6], donePartNos);
                    done();
                  }
                }
              );
            });
          });
        });
        describe('If-Match', () => {
          // the first request returns the ETag of the object, all other requests must send it as If-Match
          function nockObject(query, range, ifMatch, status, body, headers) {
            const reqheaders = {
              'x-amz-content-sha256': /.*/,
              'x-amz-date': /.*/,
              authorization: /.*/
            };
            const badheaders = [];
            if (range !== undefined) {
              reqheaders.range = range;
            }
            if (ifMatch !== undefined) {
              reqheaders['if-match'] = ifMatch;
            } else {
              badheaders.push('if-match');
            }
            return nock('https://bucket.s3.eu-west-1.amazonaws.com', {reqheaders, badheaders})
              .get('/key')
              .query(query)
              .reply(status, body, headers);
          }
          const preconditionFailed = '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message><Condition>If-Match</Condition><RequestId>QRN2ST0SDNGGGMCD</RequestId><HostId>JiyCd7RRDjasxosfjcsggJiZm6ukcqJLb/wQ7n0K07BzKkJ8qhfIu/wfCNyroNCx/ET8TOjm0Rg=</HostId></Error>';
          it('ranges: sent with all requests but the first', (t, done) => {
            const bytes = 17000000;
            nockObject({}, 'bytes=0-7999999', undefined, 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 0-7999999/${bytes}`, ETag: '"etag1"'});
            nockObject({}, 'bytes=8000000-15999999', '"etag1"', 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 8000000-15999999/${bytes}`, ETag: '"etag1"'});
            nockObject({}, 'bytes=16000000-16999999', '"etag1"', 206, Buffer.alloc(1000000), {'Content-Length': '1000000', 'Content-Range': `bytes 16000000-16999999/${bytes}`, ETag: '"etag1"'});
            pipeline(
              download({bucket:'bucket', key: 'key'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
              fs.createWriteStream(tmpFile),
              (err) => {
                if (err) {
                  done(err);
                } else {
                  assert.ok(nock.isDone());
                  const {size} = fs.statSync(tmpFile);
                  assert.deepStrictEqual(size, bytes);
                  done();
                }
              }
            );
          });
          it('ranges: object overwritten during download', (t, done) => {
            const bytes = 17000000;
            nockObject({}, 'bytes=0-7999999', undefined, 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 0-7999999/${bytes}`, ETag: '"etag1"'});
            nockObject({}, 'bytes=8000000-15999999', '"etag1"', 412, preconditionFailed, {'Content-Type': 'application/xml'});
            nockObject({}, 'bytes=16000000-16999999', '"etag1"', 412, preconditionFailed, {'Content-Type': 'application/xml'});
            pipeline(
              download({bucket:'bucket', key: 'key'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
              fs.createWriteStream(tmpFile),
              (err) => {
                if (err) {
                  assert.ok(nock.isDone());
                  assert.deepStrictEqual(err.statusCode, 412);
                  assert.deepStrictEqual(err.code, 'PreconditionFailed');
                  assert.deepStrictEqual(err.message, 'PreconditionFailed: At least one of the pre-conditions you specified did not hold');
                  done();
                } else {
                  done(new Error('must error'));
                }
              }
            );
          });
          it('parts: sent with all requests but the first', (t, done) => {
            const bytes = 16000000;
            nockObject({partNumber: '1'}, undefined, undefined, 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 0-7999999/${bytes}`, 'x-amz-mp-parts-count': '2', ETag: '"etag1-2"'});
            nockObject({partNumber: '2'}, undefined, '"etag1-2"', 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 8000000-15999999/${bytes}`, 'x-amz-mp-parts-count': '2', ETag: '"etag1-2"'});
            pipeline(
              download({bucket:'bucket', key: 'key'}, {concurrency: 4}).readStream(),
              fs.createWriteStream(tmpFile),
              (err) => {
                if (err) {
                  done(err);
                } else {
                  assert.ok(nock.isDone());
                  const {size} = fs.statSync(tmpFile);
                  assert.deepStrictEqual(size, bytes);
                  done();
                }
              }
            );
          });
          it('version: sent with all requests but the first', (t, done) => {
            const bytes = 9000000;
            nockObject({versionId: 'version'}, 'bytes=0-7999999', undefined, 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 0-7999999/${bytes}`, ETag: '"etag1"'});
            nockObject({versionId: 'version'}, 'bytes=8000000-8999999', '"etag1"', 206, Buffer.alloc(1000000), {'Content-Length': '1000000', 'Content-Range': `bytes 8000000-8999999/${bytes}`, ETag: '"etag1"'});
            pipeline(
              download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
              fs.createWriteStream(tmpFile),
              (err) => {
                if (err) {
                  done(err);
                } else {
                  assert.ok(nock.isDone());
                  const {size} = fs.statSync(tmpFile);
                  assert.deepStrictEqual(size, bytes);
                  done();
                }
              }
            );
          });
          it('not sent if the first response has no ETag', (t, done) => {
            const bytes = 9000000;
            nockObject({}, 'bytes=0-7999999', undefined, 206, Buffer.alloc(8000000), {'Content-Length': '8000000', 'Content-Range': `bytes 0-7999999/${bytes}`});
            nockObject({}, 'bytes=8000000-8999999', undefined, 206, Buffer.alloc(1000000), {'Content-Length': '1000000', 'Content-Range': `bytes 8000000-8999999/${bytes}`});
            pipeline(
              download({bucket:'bucket', key: 'key'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
              fs.createWriteStream(tmpFile),
              (err) => {
                if (err) {
                  done(err);
                } else {
                  assert.ok(nock.isDone());
                  const {size} = fs.statSync(tmpFile);
                  assert.deepStrictEqual(size, bytes);
                  done();
                }
              }
            );
          });
        });
        describe('with partSizeInMegabytes', () => {
          describe('object size < part size', () => {
            it('download error', (t, done) => {
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=0-7999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .reply(403);
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.statusCode, 403);
                    assert.deepStrictEqual(err.message, 'unexpected S3 response (403, undefined)');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
            it('empty file', (t, done) => {
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=0-7999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .reply(416, '<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message><RangeRequested>bytes=0-7999999</RangeRequested><ActualObjectSize>0</ActualObjectSize><RequestId>X98GTEXW2R90YZ2Y</RequestId><HostId>n/pHIOHiOaojuuH5uQ2JGqASSO3cPPCqrb1fHBJAVEdRu/XDLCR1VMwcVCUSv4DwwfKMxSY9wBQ=</HostId></Error>', {
                  'Content-Type': 'application/xml'
                });
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, 0);
                    done();
                  }
                }
              );
            });
            it('happy', (t, done) => {
              const bytes = 1000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('abort', (t, done) => {
              const bytes = 1000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              setTimeout(() => {
                d.abort();
              }, 100);
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.message, 'aborted');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
          });
          it('object size = part size', (t, done) => {
            const bytes = 8000000;
            nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
            pipeline(
              download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
              fs.createWriteStream(tmpFile),
              (err) => {
                if (err) {
                  done(err);
                } else {
                  assert.ok(nock.isDone());
                  const {size} = fs.statSync(tmpFile);
                  assert.deepStrictEqual(size, bytes);
                  done();
                }
              }
            );
          });
          describe('object size > part size', () => {
            it('last part size = part size', (t, done) => {
              const bytes = 24000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('download error', (t, done) => {
              const bytes = 24000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=8000000-15999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .reply(403);
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.statusCode, 403);
                    assert.deepStrictEqual(err.message, 'unexpected S3 response (403, undefined)');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
            it('last part size < part size', (t, done) => {
              const bytes = 17000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(16000000, 16999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              pipeline(
                download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('number of parts < concurrency', (t, done) => {
              const bytes = 17000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockRange(16000000, 16999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              let length;
              let active = 0;
              let activeMax = 0;
              const downloadingPartNos = [];
              const downloadedPartNos = [];
              const donePartNos = [];
              d.on('object:downloading', ({lengthInBytes}) => {
                length = lengthInBytes;
              });
              d.on('part:downloading', ({partNo}) => {
                active++;
                activeMax = Math.max(activeMax, active);
                downloadingPartNos.push(partNo);
              });
              d.on('part:downloaded', ({partNo}) => {
                downloadedPartNos.push(partNo);
              });
              d.on('part:done', ({partNo}) => {
                active--;
                donePartNos.push(partNo);
              });
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(length, bytes);
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    assert.deepStrictEqual(active, 0);
                    assert.deepStrictEqual(activeMax, 2);
                    assert.deepStrictEqual([1, 2, 3], downloadingPartNos);
                    assert.deepStrictEqual([1, 2, 3], downloadedPartNos);
                    assert.deepStrictEqual([1, 2, 3], donePartNos);
                    done();
                  }
                }
              );
            });
            it('number of parts = concurrency', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 400);
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 300);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              let active = 0;
              let activeMax = 0;
              const downloadingPartNos = [];
              const downloadedPartNos = [];
              const donePartNos = [];
              d.on('part:downloading', ({partNo}) => {
                active++;
                activeMax = Math.max(activeMax, active);
                downloadingPartNos.push(partNo);
              });
              d.on('part:downloaded', ({partNo}) => {
                downloadedPartNos.push(partNo);
              });
              d.on('part:done', ({partNo}) => {
                active--;
                donePartNos.push(partNo);
              });
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    assert.deepStrictEqual(active, 0);
                    assert.deepStrictEqual(activeMax, 4);
                    assert.deepStrictEqual([1, 2, 3, 4, 5], downloadingPartNos);
                    assert.deepStrictEqual([1, 4, 2, 5, 3], downloadedPartNos);
                    assert.deepStrictEqual([1, 2, 3, 4, 5], donePartNos);
                    done();
                  }
                }
              );
            });
            it('number of parts > concurrency', (t, done) => {
              const bytes = 41000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 500);
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 400);
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
              nockRange(32000000, 39999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 300);
              nockRange(40000000, 40999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 100);
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              let active = 0;
              let activeMax = 0;
              const downloadingPartNos = [];
              const downloadedPartNos = [];
              const donePartNos = [];
              d.on('part:downloading', ({partNo}) => {
                active++;
                activeMax = Math.max(activeMax, active);
                downloadingPartNos.push(partNo);
              });
              d.on('part:downloaded', ({partNo}) => {
                downloadedPartNos.push(partNo);
              });
              d.on('part:done', ({partNo}) => {
                active--;
                donePartNos.push(partNo);
              });
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    assert.deepStrictEqual(active, 0);
                    assert.deepStrictEqual(activeMax, 4);
                    assert.deepStrictEqual([1, 2, 3, 4, 5, 6], downloadingPartNos);
                    assert.deepStrictEqual([1, 4, 5, 3, 2, 6], downloadedPartNos);
                    assert.deepStrictEqual([1, 2, 3, 4, 5, 6], donePartNos);
                    done();
                  }
                }
              );
            });
          });
        });
        describe('S3 retries', () => {
          describe('timeout', () => {
            it('recover', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=16000000-23999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .times(4)
                .delayConnection(200)
                .reply(206, Buffer.alloc(8000000), {
                  'Content-Length': '8000000',
                  'Content-Range': `bytes 16000000-23999999/${bytes}`
                });
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4, connectionTimeoutInMilliseconds: 100});
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('too many retries', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=16000000-23999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .times(5)
                .delayConnection(200)
                .reply(206, Buffer.alloc(8000000), {
                  'Content-Length': '8000000',
                  'Content-Range': `bytes 16000000-23999999/${bytes}`
                });
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4, connectionTimeoutInMilliseconds: 100});
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.name, 'ConnectionTimeoutError');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
          });
          describe('ECONNRESET', () => {
            it('recover', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=16000000-23999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .times(4)
                .replyWithError(Object.assign(new Error('Connection reset by peer'), {code: 'ECONNRESET'}));
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('too many retries', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=16000000-23999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .times(5)
                .replyWithError(Object.assign(new Error('Connection reset by peer'), {code: 'ECONNRESET'}));
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.code, 'ECONNRESET');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
          });
          describe('5XX', () => {
            it('recover', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=16000000-23999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .times(4)
                .reply(500);
              nockRange(16000000, 23999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    done(err);
                  } else {
                    assert.ok(nock.isDone());
                    const {size} = fs.statSync(tmpFile);
                    assert.deepStrictEqual(size, bytes);
                    done();
                  }
                }
              );
            });
            it('too many retries', (t, done) => {
              const bytes = 33000000;
              nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(8000000, 15999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nock('https://bucket.s3.eu-west-1.amazonaws.com', {
                reqheaders: {
                  range: 'bytes=16000000-23999999',
                  'x-amz-content-sha256': /.*/,
                  'x-amz-date': /.*/,
                  authorization: /.*/
                }
              })
                .get('/key')
                .query({
                  versionId: 'version'
                })
                .times(5)
                .reply(500);
              nockRange(24000000, 31999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              nockRange(32000000, 32999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
              const d = download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4});
              pipeline(
                d.readStream(),
                fs.createWriteStream(tmpFile),
                (err) => {
                  if (err) {
                    assert.ok(nock.isDone());
                    assert.deepStrictEqual(err.statusCode, 500);
                    assert.deepStrictEqual(err.message, 'status code: 500');
                    done();
                  } else {
                    done(new Error('must error'));
                  }
                }
              );
            });
          });
        });
      });
      describe('file', () => {
        it('happy', (t, done) => {
          const bytes = 1000000;
          nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
          download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4}).file(tmpFile, (err) => {
            if (err) {
              done(err);
            } else {
              assert.ok(nock.isDone());
              const {size} = fs.statSync(tmpFile);
              assert.deepStrictEqual(size, bytes);
              done();
            }
          });
        });
        it('abort', (t, done) => {
          const bytes = 1000000;
          nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
          const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
          setTimeout(() => {
            d.abort();
          }, 100);
          d.file(tmpFile, (err) => {
            if (err) {
              assert.ok(nock.isDone());
              assert.deepStrictEqual(err.message, 'aborted');
              done();
            } else {
              done(new Error('must error'));
            }
          });
        });
      });
      describe('meta', () => {
        it('happy', (t, done) => {
          const bytes = 1000000;
          nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
          const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
          d.meta((err, metadata) => {
            if (err) {
              done(err);
            } else {
              assert.deepStrictEqual({lengthInBytes: bytes}, metadata);
              d.file(tmpFile, (err) => {
                if (err) {
                  done(err);
                } else {
                  assert.ok(nock.isDone());
                  const {size} = fs.statSync(tmpFile);
                  assert.deepStrictEqual(size, bytes);
                  done();
                }
              });
            }
          });
        });
        it('abort', (t, done) => {
          const bytes = 1000000;
          nockPart(1000000, 1, 1, bytes, 'bucket.s3.eu-west-1.amazonaws.com', 200);
          const d = download({bucket:'bucket', key: 'key', version: 'version'}, {concurrency: 4});
          setTimeout(() => {
            d.abort(new Error('test'));
          }, 100);
          d.meta((err) => {
            if (err) {
              assert.ok(nock.isDone());
              assert.deepStrictEqual(err.name, 'AbortError');
              done();
            } else {
              done(new Error('must error'));
            }
          });
        });
      });
    });
    describe('credentials via IMDS', () => {
      before(() => {
        nock.disableNetConnect();
      });
      after(() => {
        nock.enableNetConnect();
      });
      beforeEach(() => {
        nockImds();
      });
      beforeEach(createTmpDir);
      afterEach(() => {
        removeTmpDir();
        nock.cleanAll();
        clearCache();
      });
      describe('readStream', () => {
        it('happy', (t, done) => {
          const bytes = 8000000;
          nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
          pipeline(
            download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4}).readStream(),
            fs.createWriteStream(tmpFile),
            (err) => {
              if (err) {
                done(err);
              } else {
                assert.ok(nock.isDone());
                const {size} = fs.statSync(tmpFile);
                assert.deepStrictEqual(size, bytes);
                done();
              }
            }
          );
        });
      });
    });
    describe('credentials via options.v2AwsSdkCredentials', () => {
      before(() => {
        nock.disableNetConnect();
        process.env.AWS_REGION = 'eu-west-1';
      });
      after(() => {
        nock.enableNetConnect();
        delete process.env.AWS_REGION;
      });
      beforeEach(createTmpDir);
      afterEach(() => {
        removeTmpDir();
        nock.cleanAll();
        clearCache();
      });
      describe('readStream', () => {
        it('happy', (t, done) => {
          const bytes = 8000000;
          nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
          const v2AwsSdkCredentials = new AWS.Credentials('AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY');
          pipeline(
            download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4, v2AwsSdkCredentials}).readStream(),
            fs.createWriteStream(tmpFile),
            (err) => {
              if (err) {
                done(err);
              } else {
                assert.ok(nock.isDone());
                const {size} = fs.statSync(tmpFile);
                assert.deepStrictEqual(size, bytes);
                done();
              }
            }
          );
        });
      });
    });
    describe('credentials via options.v3AwsSdkCredentials', () => {
      before(() => {
        nock.disableNetConnect();
        process.env.AWS_REGION = 'eu-west-1';
      });
      after(() => {
        nock.enableNetConnect();
        delete process.env.AWS_REGION;
      });
      beforeEach(createTmpDir);
      afterEach(() => {
        removeTmpDir();
        nock.cleanAll();
        clearCache();
      });
      describe('readStream', () => {
        it('happy', (t, done) => {
          const bytes = 8000000;
          nockRange(0, 7999999, bytes, 'bucket.s3.eu-west-1.amazonaws.com');
          const s3 = new S3Client({credentials: {accessKeyId: 'AWS_ACCESS_KEY_ID', secretAccessKey: 'AWS_SECRET_ACCESS_KEY'}});
          const v3AwsSdkCredentials = s3.config.credentials;
          pipeline(
            download({bucket:'bucket', key: 'key', version: 'version'}, {partSizeInMegabytes: 8, concurrency: 4, v3AwsSdkCredentials}).readStream(),
            fs.createWriteStream(tmpFile),
            (err) => {
              if (err) {
                done(err);
              } else {
                assert.ok(nock.isDone());
                const {size} = fs.statSync(tmpFile);
                assert.deepStrictEqual(size, bytes);
                done();
              }
            }
          );
        });
      });
    });
  });
});

