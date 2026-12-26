var CryptPadBrowserSDK = (function (exports) {
	'use strict';

	var commonjsGlobal = typeof globalThis !== 'undefined' ? globalThis : typeof window !== 'undefined' ? window : typeof global !== 'undefined' ? global : typeof self !== 'undefined' ? self : {};

	function getDefaultExportFromCjs (x) {
		return x && x.__esModule && Object.prototype.hasOwnProperty.call(x, 'default') ? x['default'] : x;
	}

	var chainpadListmap = {exports: {}};

	var chainpadNetflux = {exports: {}};

	var netfluxClient = {exports: {}};

	/*
	 * Copyright 2024 XWiki SAS
	 *
	 * This is free software; you can redistribute it and/or modify it
	 * under the terms of the GNU Lesser General Public License as
	 * published by the Free Software Foundation; either version 2.1 of
	 * the License, or (at your option) any later version.
	 *
	 * This software is distributed in the hope that it will be useful,
	 * but WITHOUT ANY WARRANTY; without even the implied warranty of
	 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
	 * Lesser General Public License for more details.
	 *
	 * You should have received a copy of the GNU Lesser General Public
	 * License along with this software; if not, write to the Free
	 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
	 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
	 */

	var hasRequiredNetfluxClient;

	function requireNetfluxClient () {
		if (hasRequiredNetfluxClient) return netfluxClient.exports;
		hasRequiredNetfluxClient = 1;
		(function (module) {
			/*global: WebSocket */
			(function () {
			var factory = function () {

			    // How much lag before we send a ping
			    var MAX_LAG_BEFORE_PING = 15000;

			    // How much of a lag we accept before we will drop the socket.
			    // The connection is kept alive as long as we receive at least one message in this time interval. When we are alone
			    // the only messages we receive are the replies to our pings. The ping messages are sent at regular intervals, see
			    // PING_CYCLE. Browsers are throttling the timers used by inactive tabs to one execution per 60 seconds. This means
			    // that ping messages are sent only once per 60 seconds for inactive tabs. Moreover, we need to leave some time for
			    // the pong reply to reach us, before we close the WebSocket connection. Limiting the ping-pong round-trip to
			    // 2xMAX_LAG_BEFORE_PING looks like a safe choice.
			    var MAX_LAG_BEFORE_DISCONNECT = 60000 + MAX_LAG_BEFORE_PING * 2;

			    // How often to ping the server
			    var PING_CYCLE = 5000;

			    // How long before we decide we could not make a websocket to the server.
			    var REQUEST_TIMEOUT = 30000;

			    // If we try to close the websocket but it fails to close,
			    // how long before we discard the socket and start a new one.
			    var FORCE_CLOSE_TIMEOUT = 10000;

			    // If we are unable to connect to the server (don't get a connection),
			    // this is how often we will retry to connect.
			    var RECONNECT_LOOP_CYCLE = 7000;

			    // Maximum number of messages sent to the server per second
			    const SEND_RATE_LIMIT = 100;


			    var NOFUNC = function () {};

			    var now = function now() {
			        return new Date().getTime();
			    };

			    var getLag = function (ctx) {
			        if (!ctx.ws) { return null; }
			        if (!ctx.pingOutstanding) { return ctx.lastObservedLag; }
			        return Math.max(now() - ctx.timeOfLastPingSent, ctx.lastObservedLag);
			    };

			    var setTimeoutX = function (ctx, func, time) {
			        ctx.timeouts.push(setTimeout(func, time));
			    };

			    var closeWebsocket = function (ctx, offline) {
			        if (!ctx.ws) { return; }
			        ctx.ws.onmessage = NOFUNC;
			        ctx.ws.onopen = NOFUNC;
			        ctx.ws.close();
			        // If we manually close the websocket because of a connection loss, we can
			        // instantly call the handlers to notify the user as fast as possible
			        if (offline) {
			            ctx.ws.onclose({ reason: "offline" });
			            return;
			        }
			        setTimeoutX(ctx, function () {
			            // onclose nulls this
			            if (!ctx.ws) { return; }
			            ctx.ws.onclose({ reason: "forced closed because websocket failed to close" });
			        }, FORCE_CLOSE_TIMEOUT);
			    };

			    const sendQueue = []; // messages waiting to be sent
			    const sentLimit = []; // exact time of SEND_RATE_LIMIT sent during last second
			    let queueTo;

			    const sendMsg = (ctx, content) => {
			        if (!ctx.ws) { return; }
			        sentLimit.push(now());
			        ctx.ws.send(JSON.stringify(content));
			    };

			    // Clean sentLimit array by removing timestamps older than 1s ago
			    const cleanLimit = () => {
			        const n = now();
			        while(typeof(sentLimit[0]) === "number" && (n - sentLimit[0]) > 1000) {
			            sentLimit.shift();
			        }
			        return 1000 - (n - sentLimit[0]) + 1;
			    };

			    // Empty the queue when sentLimit array has been cleaned
			    const emptyQueue = (ctx) => {
			        cleanLimit();
			        // Send as many messages as possible without going over SEND_RATE_LIMIT
			        while (sentLimit.length < SEND_RATE_LIMIT && sendQueue.length) {
			            const msg = sendQueue.shift();
			            sendMsg(ctx, msg);
			        }

			        // And create a timeout for the remaining messages in the queue
			        if (sendQueue.length) { // implies sendLimit >= SEND_RATE_LIMIT
			            const next = 1000 - (now - sentLimit[0]) + 1;
			            clearTimeout(queueTo);
			            queueTo = setTimeout(() => {
			                emptyQueue(ctx);
			            }, next);
			        }
			    };

			    var send = function (ctx, content) {
			        if (!ctx.ws) { return false; }

			        // If we already have a queue, push to the end of the queue
			        if (sendQueue.length) {
			            sendQueue.push(content);
			            return true;
			        }

			        // Otherwise, check if we have to create a queue
			        const timeBeforeAllowed = cleanLimit();
			        if (sentLimit.length >= SEND_RATE_LIMIT) {
			            sendQueue.push(content);
			            clearTimeout(queueTo);
			            queueTo = setTimeout(() => {
			                emptyQueue(ctx);
			            }, timeBeforeAllowed);
			            return true;
			        }

			        // No rate limiting: send the message
			        sendMsg(ctx, content);
			        return true;
			    };

			    var networkSendTo = function networkSendTo(ctx, peerId, content) {
			        var seq = ctx.seq++;
			        var message = [seq, 'MSG', peerId, content];
			        var sent = send(ctx, message);
			        return new Promise(function (res, rej) {
			            if (!sent) {
			                return void rej({type: 'DISCONNECTED', message: JSON.stringify(message)});
			            }
			            ctx.requests[seq] = { reject: rej, resolve: res, time: now() };
			        });
			    };

			    var channelBcast = function channelBcast(ctx, chanId, content) {
			        var chan = ctx.channels[chanId];
			        var seq = ctx.seq++;
			        var message = [seq, 'MSG', chanId, content];
			        if (!chan) {
			            return new Promise(function (res, rej) {
			                rej({type: 'NO_SUCH_CHANNEL', message: JSON.stringify(message)});
			            });
			        }
			        var sent = send(ctx, message);
			        return new Promise(function (res, rej) {
			            if (!sent) {
			                return void rej({type: 'DISCONNECTED', message: JSON.stringify(message)});
			            }
			            ctx.requests[seq] = {
			                channel: chan,
			                reject: rej,
			                resolve: res,
			                time: now()
			            };
			        });
			    };

			    var channelLeave = function channelLeave(ctx, chanId, reason) {
			        var chan = ctx.channels[chanId];
			        if (!chan) { return void console.debug('no such channel', chanId); }

			        delete ctx.channels[chanId];
			        if (!ctx.ws || ctx.ws.readyState !== 1) { return; } // the websocket connection is not opened

			        var seq = ctx.seq++;
			        send(ctx, [seq, 'LEAVE', chanId, reason]);
			        var emptyFunction = function() {};
			        ctx.requests[seq] = { reject: emptyFunction, resolve: emptyFunction, time: now() };
			    };

			    var makeEventHandlers = function makeEventHandlers(ctx, mappings) {
			        return function (name, handler) {
			            var handlers = mappings[name];
			            if (!handlers) {
			                throw new Error("no such event " + name);
			            }
			            handlers.push(handler);
			        };
			    };

			    var removeEventHandler = function (ctx, name, handler, mappings) {
			        var handlers = mappings[name];
			        if (!handlers) {
			            throw new Error("no such event " + name);
			        }
			        var idx = handlers.indexOf(handler);
			        if (idx === -1) { return; }
			        handlers.splice(idx, 1);
			    };

			    var mkChannel = function mkChannel(ctx, id, priority) {
			        if (ctx.channels[id]) {
			            // If the channel exist, don't try to join it a second time
			            return new Promise(function (res /*, rej */) {
			                res(ctx.channels[id]);
			            });
			        }
			        var q = ctx.queues.p2;
			        if (priority === 1) { q = ctx.queues.p1; }
			        else if (priority === 3) { q = ctx.queues.p3; }
			        var internal = {
			            queue: q,
			            onMessage: [],
			            onJoin: [],
			            onLeave: [],
			            members: [],
			            jSeq: ctx.seq++
			        };
			        var mappings = { message: internal.onMessage, join: internal.onJoin, leave: internal.onLeave };
			        var chan = {
			            _: internal,
			            time: now(),
			            id: id,
			            members: internal.members,
			            bcast: function bcast(msg) {
			                return channelBcast(ctx, chan.id, msg);
			            },
			            leave: function leave(reason) {
			                return channelLeave(ctx, chan.id, reason);
			            },
			            on: makeEventHandlers(ctx, mappings),
			            off: function (name, handler) { removeEventHandler(ctx, name, handler, mappings); }
			        };
			        ctx.requests[internal.jSeq] = chan;
			        var message = [internal.jSeq, 'JOIN', id];
			        var sent = send(ctx, message);

			        return new Promise(function (res, rej) {
			            if (!sent) {
			                return void rej({type: 'DISCONNECTED', message: JSON.stringify(message)});
			            }
			            chan._.resolve = res;
			            chan._.reject = rej;
			        });
			    };

			    var disconnect = function (ctx) {
			        if (ctx.ws) {
			            var onclose = ctx.ws.onclose;
			            ctx.ws.onclose = NOFUNC;
			            ctx.ws.close();
			            // this reason string is matched in other code so don't change it.
			            onclose({ reason: "network.disconnect() called" });
			        }
			        ctx.timeouts.forEach(clearTimeout);
			        ctx.timeouts = [];
			    };

			    var mkNetwork = function mkNetwork(ctx) {
			        var mappings = { message: ctx.onMessage, disconnect: ctx.onDisconnect, reconnect: ctx.onReconnect };
			        var network = {
			            webChannels: ctx.channels,
			            getLag: function _getLag() {
			                return getLag(ctx);
			            },
			            sendto: function sendto(peerId, content) {
			                return networkSendTo(ctx, peerId, content);
			            },
			            join: function join(chanId, priority) {
			                return mkChannel(ctx, chanId, priority);
			            },
			            disconnect: function () {
			                return disconnect(ctx);
			            },
			            on: makeEventHandlers(ctx, mappings),
			            off: function (name, handler) { removeEventHandler(ctx, name, handler, mappings); }
			        };
			        network.__defineGetter__("webChannels", function () {
			            return Object.keys(ctx.channels).map(function (k) {
			                return ctx.channels[k];
			            });
			        });
			        return network;
			    };

			    // The WebSocket implementation automatically queues incoming messages while they are handled
			    // synchronously in our code. As long as  this queue is not empty, it will trigger the
			    // "onmessage" event synchronously just after the previous message has been processed.
			    // This means all our other operations are not executed until all the queued messages
			    // went through. This is a problem especially for the PING system because it may delay
			    // the "PING" sent to the server and then consider us offline when the timeOfLastPing is over
			    // the limit.
			    // The following code implements a custom queue. The WebSocket "onmessage" handler now only
			    // pushes imcoming messages to our custom queue. Each message is then handled one at a time
			    // asynchrnously using a setTimeout. With this code, the PING interval check can be executed
			    // between two messages.
			    var process = function (ctx) {
			        if (ctx.queues.busy) { return; }
			        var next = function () {
			            var obj =   ctx.queues.p1.shift() ||
			                        ctx.queues.p2.shift() ||
			                        ctx.queues.p3.shift();
			            if (!obj) {
			                ctx.queues.busy = false;
			                return;
			            }
			            ctx.queues.busy = true;
			            var handlers = obj.h;
			            var msg = obj.msg;
			            Promise.resolve().then(() => {
			                if (obj.resolve) {
			                    obj.resolve();
			                } else {
			                    handlers.forEach(function (h) {
			                        try {
			                            h(msg[4], msg[1]);
			                        } catch (e) {
			                            console.error(e);
			                        }
			                    });
			                }
			            }).then(next);
			        };
			        next();
			    };

			    var onMessage = function onMessage(ctx, evt) {
			        var msg = void 0;
			        try {
			            msg = JSON.parse(evt.data);
			        } catch (e) {
			            console.log(e.stack);return;
			        }
			        ctx.timeOfLastMsgReceived = now();
			        if (msg[0] !== 0) {
			            var req = ctx.requests[msg[0]];
			            if (!req) {
			                console.log("error: " + JSON.stringify(msg));
			                return;
			            }
			            delete ctx.requests[msg[0]];
			            if (msg[1] === 'ACK') {
			                if (req.ping) {
			                    // ACK of a PING
			                    ctx.lastObservedLag = now() - Number(req.ping);
			                    ctx.timeOfLastPingReceived = now();
			                    ctx.pingOutstanding--;
			                    return;
			                }
			                if (req.channel) {
			                    const chan = req.channel;
			                    let q = ctx.queues.p2;
			                    if (chan._.queue) { q = chan._.queue; }
			                    q.push({
			                        msg: msg,
			                        resolve: req.resolve
			                    });
			                    process(ctx);
			                    return;
			                }
			                req.resolve();
			            } else if (msg[1] === 'JACK') {
			                if (req._) {
			                    // Channel join request...
			                    if (!msg[2]) {
			                        throw new Error("wrong type of ACK for channel join");
			                    }
			                    req.id = msg[2];
			                    ctx.channels[req.id] = req;
			                    return;
			                }
			                req.resolve();
			            } else if (msg[1] === 'ERROR') {
			                if (typeof req.reject === "function") {
			                    req.reject({ type: msg[2], message: msg[3] });
			                } else if (req._ && typeof req._.reject === "function") {
			                    if (msg[2] === 'EJOINED' && !ctx.channels[msg[3]]) {
			                        // The server still sees us in the channel but we're not.
			                        // Add the channel to the list and wait for the JOIN messages.
			                        // The Promise will be resolve in the 'JOIN' section.
			                        req.id = msg[3];
			                        ctx.channels[req.id] = req;
			                        return;
			                    }
			                    req._.reject({ type: msg[2], message: msg[3] });
			                } else {
			                    console.error(msg);
			                }
			            } else {
			                req.reject({ type: 'UNKNOWN', message: JSON.stringify(msg) });
			            }
			            return;
			        }

			        if (msg[2] === 'IDENT') {
			            ctx.uid = msg[3];
			            ctx.ws._onident();
			            ctx.pingInterval = setInterval(function () {
			                if (now() - ctx.timeOfLastPingReceived < MAX_LAG_BEFORE_PING) { return; }
			                if (now() - ctx.timeOfLastMsgReceived > MAX_LAG_BEFORE_DISCONNECT) {
			                    closeWebsocket(ctx);
			                }
			                if (ctx.pingOutstanding) { return; }
			                var seq = ctx.seq++;
			                var currentDate = now();
			                ctx.timeOfLastPingSent = currentDate;
			                ctx.pingOutstanding++;
			                ctx.requests[seq] = { time: currentDate, ping: currentDate };
			                send(ctx, [seq, 'PING']);
			            }, PING_CYCLE);

			            return;
			        } else if (!ctx.uid) {
			            // extranious message, waiting for an ident.
			            return;
			        }
			        if (msg[2] === 'PING') {
			            msg[2] = 'PONG';
			            send(ctx, msg);
			            return;
			        }

			        if (msg[2] === 'MSG') {
			            var handlers = void 0;
			            var q = ctx.queues.p2;
			            if (msg[3] === ctx.uid) {
			                handlers = ctx.onMessage;
			                if (typeof(msg[5]) === "number") {
			                    if (msg[5] === 1) { q = ctx.queues.p1; }
			                    if (msg[5] === 3) { q = ctx.queues.p3; }
			                }
			            } else {
			                var chan = ctx.channels[msg[3]];
			                if (!chan) {
			                    console.log("message to non-existent chan " + JSON.stringify(msg));
			                    return;
			                }
			                handlers = chan._.onMessage;
			                if (chan._.queue) { q = chan._.queue; }
			            }
			            q.push({
			                msg: msg,
			                h: handlers
			            });
			            //console.warn(ctx.queues.p1.length, ctx.queues.p2.length, ctx.queues.p3.length);
			            /*handlers.queue = handlers.queue || [];
			            handlers.queue.push(msg);*/
			            process(ctx);
			        }

			        if (msg[2] === 'LEAVE') {
			            var _chan = ctx.channels[msg[3]];
			            if (!_chan) {
			                if (msg[1] !== ctx.uid) {
			                    console.log("leaving non-existent chan " + JSON.stringify(msg));
			                }
			                return;
			            }
			            var leaveIdx = _chan._.members.indexOf(msg[1]);
			            if (leaveIdx !== -1) {
			                _chan._.members.splice(leaveIdx, 1);
			            }
			            _chan._.onLeave.forEach(function (h) {
			                try {
			                    h(msg[1], msg[4]);
			                } catch (e) {
			                    console.log(e.stack);
			                }
			            });
			        }

			        if (msg[2] === 'JOIN') {
			            var _chan2 = ctx.channels[msg[3]];
			            if (!_chan2) {
			                console.log("ERROR: join to non-existent chan " + JSON.stringify(msg));
			                return;
			            }
			            if (_chan2._.members.indexOf(msg[1]) !== -1) { return; }
			            // have we yet fully joined the chan?
			            var synced = _chan2._.members.indexOf(ctx.uid) !== -1;
			            _chan2._.members.push(msg[1]);
			            if (!synced && msg[1] === ctx.uid) {
			                // sync the channel join event
			                _chan2.myID = ctx.uid;
			                _chan2._.resolve(_chan2);
			            }
			            if (synced) {
			                _chan2._.onJoin.forEach(function (h) {
			                    try {
			                        h(msg[1]);
			                    } catch (e) {
			                        console.log(e.stack);
			                    }
			                });
			            }
			        }
			    };

			    var connect = function connect(websocketURL, makeWebsocket) {
			        makeWebsocket = makeWebsocket || function (url) { return new globalThis.WebSocket(url); };
			        var ctx = {
			            ws: null,
			            seq: 1,
			            uid: null,
			            network: null,
			            channels: {},
			            onMessage: [],
			            onDisconnect: [],
			            onReconnect: [],
			            timeouts: [],
			            requests: {},
			            pingInterval: null,

			            queues: {
			                p1: [],
			                p2: [],
			                p3: []
			            },

			            timeOfLastPingSent: -1,
			            timeOfLastPingReceived: -1,
			            timeOfLastMsgReceived: -1,
			            lastObservedLag: 0,
			            pingOutstanding: 0
			        };
			        ctx.network = mkNetwork(ctx);

			        // For the returned promise, after the promise is resolved/rejected these will be NOFUNC'd.
			        var promiseResolve = NOFUNC;
			        var promiseReject = NOFUNC;

			        if (typeof(window) !== 'undefined') {
			            window.addEventListener("offline", function () {
			                if (['localhost', '127.0.0.1', ''].indexOf(window.location.hostname) !== -1) {
			                    // We can still access localhost, even offline
			                    return;
			                }
			                closeWebsocket(ctx, true);
			            });
			        }

			        var connectWs = function () {
			            var ws = ctx.ws = makeWebsocket(websocketURL);
			            ctx.timeOfLastPingSent = ctx.timeOfLastPingReceived = now();
			            ctx.timeOfLastMsgReceived = now();
			            ws.onmessage = function (msg) { return onMessage(ctx, msg); };
			            ws.onclose = function (evt) {
			                ws.onclose = NOFUNC;
			                clearInterval(ctx.pingInterval);
			                ctx.timeouts.forEach(clearTimeout);
			                ctx.ws = null;
			                if (ctx.uid) {
			                    ctx.uid = null;
			                    ctx.onDisconnect.forEach(function (h) {
			                        try {
			                            h(evt.reason);
			                        } catch (e) {
			                            console.log(e.stack);
			                        }
			                    });
			                }
			                // If the "onclose" comes from a "disconnect" call, the following timeout will be cleared
			                // in the disconnect function to make sure we won't reconnect.
			                // If the following line is turned async, we need another way to detect intentional close
			                setTimeoutX(ctx, connectWs, (ctx.uid) ? 0 : RECONNECT_LOOP_CYCLE);
			            };
			            ws.onopen = function () {
			                setTimeoutX(ctx, function () {
			                    if (ctx.uid) { return; }
			                    promiseReject({ type: 'TIMEOUT', message: 'waited ' + REQUEST_TIMEOUT + 'ms' });
			                    promiseResolve = promiseReject = NOFUNC;
			                    closeWebsocket(ctx);
			                }, REQUEST_TIMEOUT);
			            };
			            ctx.ws._onident = function () {
			                // This is to use the time of IDENT minus the connect time to guess a ping reception
			                ctx.timeOfLastPingReceived = now();
			                ctx.timeOfLastMsgReceived = now();
			                ctx.lastObservedLag = now() - ctx.timeOfLastPingSent;

			                if (promiseResolve !== NOFUNC) {
			                    promiseResolve(ctx.network);
			                    promiseResolve = promiseReject = NOFUNC;
			                } else {
			                    ctx.channels = {};
			                    ctx.requests = {};
			                    ctx.pingOutstanding = 0;
			                    ctx.onReconnect.forEach(function (h) {
			                       try {
			                            h(ctx.uid);
			                        } catch (e) {
			                            console.log(e.stack);
			                        }
			                    });
			                }
			            };
			        };

			        return new Promise(function (resolve, reject) {
			            promiseResolve = resolve;
			            promiseReject = reject;
			            connectWs();
			        });
			    };

			    return { connect: connect };
			};

			    if (module.exports) {
			        module.exports = factory();
			    } else {
			        window.netflux_websocket = factory();
			    }
			}());
		} (netfluxClient));
		return netfluxClient.exports;
	}

	function commonjsRequire(path) {
		throw new Error('Could not dynamically require "' + path + '". Please configure the dynamicRequireTargets or/and ignoreDynamicRequires option of @rollup/plugin-commonjs appropriately for this require call to work.');
	}

	var naclFast = {exports: {}};

	var hasRequiredNaclFast;

	function requireNaclFast () {
		if (hasRequiredNaclFast) return naclFast.exports;
		hasRequiredNaclFast = 1;
		(function (module) {
			(function(nacl) {

			// Ported in 2014 by Dmitry Chestnykh and Devi Mandiri.
			// Public domain.
			//
			// Implementation derived from TweetNaCl version 20140427.
			// See for details: http://tweetnacl.cr.yp.to/

			var gf = function(init) {
			  var i, r = new Float64Array(16);
			  if (init) for (i = 0; i < init.length; i++) r[i] = init[i];
			  return r;
			};

			//  Pluggable, initialized in high-level API below.
			var randombytes = function(/* x, n */) { throw new Error('no PRNG'); };

			var _0 = new Uint8Array(16);
			var _9 = new Uint8Array(32); _9[0] = 9;

			var gf0 = gf(),
			    gf1 = gf([1]),
			    _121665 = gf([0xdb41, 1]),
			    D = gf([0x78a3, 0x1359, 0x4dca, 0x75eb, 0xd8ab, 0x4141, 0x0a4d, 0x0070, 0xe898, 0x7779, 0x4079, 0x8cc7, 0xfe73, 0x2b6f, 0x6cee, 0x5203]),
			    D2 = gf([0xf159, 0x26b2, 0x9b94, 0xebd6, 0xb156, 0x8283, 0x149a, 0x00e0, 0xd130, 0xeef3, 0x80f2, 0x198e, 0xfce7, 0x56df, 0xd9dc, 0x2406]),
			    X = gf([0xd51a, 0x8f25, 0x2d60, 0xc956, 0xa7b2, 0x9525, 0xc760, 0x692c, 0xdc5c, 0xfdd6, 0xe231, 0xc0a4, 0x53fe, 0xcd6e, 0x36d3, 0x2169]),
			    Y = gf([0x6658, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666]),
			    I = gf([0xa0b0, 0x4a0e, 0x1b27, 0xc4ee, 0xe478, 0xad2f, 0x1806, 0x2f43, 0xd7a7, 0x3dfb, 0x0099, 0x2b4d, 0xdf0b, 0x4fc1, 0x2480, 0x2b83]);

			function ts64(x, i, h, l) {
			  x[i]   = (h >> 24) & 0xff;
			  x[i+1] = (h >> 16) & 0xff;
			  x[i+2] = (h >>  8) & 0xff;
			  x[i+3] = h & 0xff;
			  x[i+4] = (l >> 24)  & 0xff;
			  x[i+5] = (l >> 16)  & 0xff;
			  x[i+6] = (l >>  8)  & 0xff;
			  x[i+7] = l & 0xff;
			}

			function vn(x, xi, y, yi, n) {
			  var i,d = 0;
			  for (i = 0; i < n; i++) d |= x[xi+i]^y[yi+i];
			  return (1 & ((d - 1) >>> 8)) - 1;
			}

			function crypto_verify_16(x, xi, y, yi) {
			  return vn(x,xi,y,yi,16);
			}

			function crypto_verify_32(x, xi, y, yi) {
			  return vn(x,xi,y,yi,32);
			}

			function core_salsa20(o, p, k, c) {
			  var j0  = c[ 0] & 0xff | (c[ 1] & 0xff)<<8 | (c[ 2] & 0xff)<<16 | (c[ 3] & 0xff)<<24,
			      j1  = k[ 0] & 0xff | (k[ 1] & 0xff)<<8 | (k[ 2] & 0xff)<<16 | (k[ 3] & 0xff)<<24,
			      j2  = k[ 4] & 0xff | (k[ 5] & 0xff)<<8 | (k[ 6] & 0xff)<<16 | (k[ 7] & 0xff)<<24,
			      j3  = k[ 8] & 0xff | (k[ 9] & 0xff)<<8 | (k[10] & 0xff)<<16 | (k[11] & 0xff)<<24,
			      j4  = k[12] & 0xff | (k[13] & 0xff)<<8 | (k[14] & 0xff)<<16 | (k[15] & 0xff)<<24,
			      j5  = c[ 4] & 0xff | (c[ 5] & 0xff)<<8 | (c[ 6] & 0xff)<<16 | (c[ 7] & 0xff)<<24,
			      j6  = p[ 0] & 0xff | (p[ 1] & 0xff)<<8 | (p[ 2] & 0xff)<<16 | (p[ 3] & 0xff)<<24,
			      j7  = p[ 4] & 0xff | (p[ 5] & 0xff)<<8 | (p[ 6] & 0xff)<<16 | (p[ 7] & 0xff)<<24,
			      j8  = p[ 8] & 0xff | (p[ 9] & 0xff)<<8 | (p[10] & 0xff)<<16 | (p[11] & 0xff)<<24,
			      j9  = p[12] & 0xff | (p[13] & 0xff)<<8 | (p[14] & 0xff)<<16 | (p[15] & 0xff)<<24,
			      j10 = c[ 8] & 0xff | (c[ 9] & 0xff)<<8 | (c[10] & 0xff)<<16 | (c[11] & 0xff)<<24,
			      j11 = k[16] & 0xff | (k[17] & 0xff)<<8 | (k[18] & 0xff)<<16 | (k[19] & 0xff)<<24,
			      j12 = k[20] & 0xff | (k[21] & 0xff)<<8 | (k[22] & 0xff)<<16 | (k[23] & 0xff)<<24,
			      j13 = k[24] & 0xff | (k[25] & 0xff)<<8 | (k[26] & 0xff)<<16 | (k[27] & 0xff)<<24,
			      j14 = k[28] & 0xff | (k[29] & 0xff)<<8 | (k[30] & 0xff)<<16 | (k[31] & 0xff)<<24,
			      j15 = c[12] & 0xff | (c[13] & 0xff)<<8 | (c[14] & 0xff)<<16 | (c[15] & 0xff)<<24;

			  var x0 = j0, x1 = j1, x2 = j2, x3 = j3, x4 = j4, x5 = j5, x6 = j6, x7 = j7,
			      x8 = j8, x9 = j9, x10 = j10, x11 = j11, x12 = j12, x13 = j13, x14 = j14,
			      x15 = j15, u;

			  for (var i = 0; i < 20; i += 2) {
			    u = x0 + x12 | 0;
			    x4 ^= u<<7 | u>>>(32-7);
			    u = x4 + x0 | 0;
			    x8 ^= u<<9 | u>>>(32-9);
			    u = x8 + x4 | 0;
			    x12 ^= u<<13 | u>>>(32-13);
			    u = x12 + x8 | 0;
			    x0 ^= u<<18 | u>>>(32-18);

			    u = x5 + x1 | 0;
			    x9 ^= u<<7 | u>>>(32-7);
			    u = x9 + x5 | 0;
			    x13 ^= u<<9 | u>>>(32-9);
			    u = x13 + x9 | 0;
			    x1 ^= u<<13 | u>>>(32-13);
			    u = x1 + x13 | 0;
			    x5 ^= u<<18 | u>>>(32-18);

			    u = x10 + x6 | 0;
			    x14 ^= u<<7 | u>>>(32-7);
			    u = x14 + x10 | 0;
			    x2 ^= u<<9 | u>>>(32-9);
			    u = x2 + x14 | 0;
			    x6 ^= u<<13 | u>>>(32-13);
			    u = x6 + x2 | 0;
			    x10 ^= u<<18 | u>>>(32-18);

			    u = x15 + x11 | 0;
			    x3 ^= u<<7 | u>>>(32-7);
			    u = x3 + x15 | 0;
			    x7 ^= u<<9 | u>>>(32-9);
			    u = x7 + x3 | 0;
			    x11 ^= u<<13 | u>>>(32-13);
			    u = x11 + x7 | 0;
			    x15 ^= u<<18 | u>>>(32-18);

			    u = x0 + x3 | 0;
			    x1 ^= u<<7 | u>>>(32-7);
			    u = x1 + x0 | 0;
			    x2 ^= u<<9 | u>>>(32-9);
			    u = x2 + x1 | 0;
			    x3 ^= u<<13 | u>>>(32-13);
			    u = x3 + x2 | 0;
			    x0 ^= u<<18 | u>>>(32-18);

			    u = x5 + x4 | 0;
			    x6 ^= u<<7 | u>>>(32-7);
			    u = x6 + x5 | 0;
			    x7 ^= u<<9 | u>>>(32-9);
			    u = x7 + x6 | 0;
			    x4 ^= u<<13 | u>>>(32-13);
			    u = x4 + x7 | 0;
			    x5 ^= u<<18 | u>>>(32-18);

			    u = x10 + x9 | 0;
			    x11 ^= u<<7 | u>>>(32-7);
			    u = x11 + x10 | 0;
			    x8 ^= u<<9 | u>>>(32-9);
			    u = x8 + x11 | 0;
			    x9 ^= u<<13 | u>>>(32-13);
			    u = x9 + x8 | 0;
			    x10 ^= u<<18 | u>>>(32-18);

			    u = x15 + x14 | 0;
			    x12 ^= u<<7 | u>>>(32-7);
			    u = x12 + x15 | 0;
			    x13 ^= u<<9 | u>>>(32-9);
			    u = x13 + x12 | 0;
			    x14 ^= u<<13 | u>>>(32-13);
			    u = x14 + x13 | 0;
			    x15 ^= u<<18 | u>>>(32-18);
			  }
			   x0 =  x0 +  j0 | 0;
			   x1 =  x1 +  j1 | 0;
			   x2 =  x2 +  j2 | 0;
			   x3 =  x3 +  j3 | 0;
			   x4 =  x4 +  j4 | 0;
			   x5 =  x5 +  j5 | 0;
			   x6 =  x6 +  j6 | 0;
			   x7 =  x7 +  j7 | 0;
			   x8 =  x8 +  j8 | 0;
			   x9 =  x9 +  j9 | 0;
			  x10 = x10 + j10 | 0;
			  x11 = x11 + j11 | 0;
			  x12 = x12 + j12 | 0;
			  x13 = x13 + j13 | 0;
			  x14 = x14 + j14 | 0;
			  x15 = x15 + j15 | 0;

			  o[ 0] = x0 >>>  0 & 0xff;
			  o[ 1] = x0 >>>  8 & 0xff;
			  o[ 2] = x0 >>> 16 & 0xff;
			  o[ 3] = x0 >>> 24 & 0xff;

			  o[ 4] = x1 >>>  0 & 0xff;
			  o[ 5] = x1 >>>  8 & 0xff;
			  o[ 6] = x1 >>> 16 & 0xff;
			  o[ 7] = x1 >>> 24 & 0xff;

			  o[ 8] = x2 >>>  0 & 0xff;
			  o[ 9] = x2 >>>  8 & 0xff;
			  o[10] = x2 >>> 16 & 0xff;
			  o[11] = x2 >>> 24 & 0xff;

			  o[12] = x3 >>>  0 & 0xff;
			  o[13] = x3 >>>  8 & 0xff;
			  o[14] = x3 >>> 16 & 0xff;
			  o[15] = x3 >>> 24 & 0xff;

			  o[16] = x4 >>>  0 & 0xff;
			  o[17] = x4 >>>  8 & 0xff;
			  o[18] = x4 >>> 16 & 0xff;
			  o[19] = x4 >>> 24 & 0xff;

			  o[20] = x5 >>>  0 & 0xff;
			  o[21] = x5 >>>  8 & 0xff;
			  o[22] = x5 >>> 16 & 0xff;
			  o[23] = x5 >>> 24 & 0xff;

			  o[24] = x6 >>>  0 & 0xff;
			  o[25] = x6 >>>  8 & 0xff;
			  o[26] = x6 >>> 16 & 0xff;
			  o[27] = x6 >>> 24 & 0xff;

			  o[28] = x7 >>>  0 & 0xff;
			  o[29] = x7 >>>  8 & 0xff;
			  o[30] = x7 >>> 16 & 0xff;
			  o[31] = x7 >>> 24 & 0xff;

			  o[32] = x8 >>>  0 & 0xff;
			  o[33] = x8 >>>  8 & 0xff;
			  o[34] = x8 >>> 16 & 0xff;
			  o[35] = x8 >>> 24 & 0xff;

			  o[36] = x9 >>>  0 & 0xff;
			  o[37] = x9 >>>  8 & 0xff;
			  o[38] = x9 >>> 16 & 0xff;
			  o[39] = x9 >>> 24 & 0xff;

			  o[40] = x10 >>>  0 & 0xff;
			  o[41] = x10 >>>  8 & 0xff;
			  o[42] = x10 >>> 16 & 0xff;
			  o[43] = x10 >>> 24 & 0xff;

			  o[44] = x11 >>>  0 & 0xff;
			  o[45] = x11 >>>  8 & 0xff;
			  o[46] = x11 >>> 16 & 0xff;
			  o[47] = x11 >>> 24 & 0xff;

			  o[48] = x12 >>>  0 & 0xff;
			  o[49] = x12 >>>  8 & 0xff;
			  o[50] = x12 >>> 16 & 0xff;
			  o[51] = x12 >>> 24 & 0xff;

			  o[52] = x13 >>>  0 & 0xff;
			  o[53] = x13 >>>  8 & 0xff;
			  o[54] = x13 >>> 16 & 0xff;
			  o[55] = x13 >>> 24 & 0xff;

			  o[56] = x14 >>>  0 & 0xff;
			  o[57] = x14 >>>  8 & 0xff;
			  o[58] = x14 >>> 16 & 0xff;
			  o[59] = x14 >>> 24 & 0xff;

			  o[60] = x15 >>>  0 & 0xff;
			  o[61] = x15 >>>  8 & 0xff;
			  o[62] = x15 >>> 16 & 0xff;
			  o[63] = x15 >>> 24 & 0xff;
			}

			function core_hsalsa20(o,p,k,c) {
			  var j0  = c[ 0] & 0xff | (c[ 1] & 0xff)<<8 | (c[ 2] & 0xff)<<16 | (c[ 3] & 0xff)<<24,
			      j1  = k[ 0] & 0xff | (k[ 1] & 0xff)<<8 | (k[ 2] & 0xff)<<16 | (k[ 3] & 0xff)<<24,
			      j2  = k[ 4] & 0xff | (k[ 5] & 0xff)<<8 | (k[ 6] & 0xff)<<16 | (k[ 7] & 0xff)<<24,
			      j3  = k[ 8] & 0xff | (k[ 9] & 0xff)<<8 | (k[10] & 0xff)<<16 | (k[11] & 0xff)<<24,
			      j4  = k[12] & 0xff | (k[13] & 0xff)<<8 | (k[14] & 0xff)<<16 | (k[15] & 0xff)<<24,
			      j5  = c[ 4] & 0xff | (c[ 5] & 0xff)<<8 | (c[ 6] & 0xff)<<16 | (c[ 7] & 0xff)<<24,
			      j6  = p[ 0] & 0xff | (p[ 1] & 0xff)<<8 | (p[ 2] & 0xff)<<16 | (p[ 3] & 0xff)<<24,
			      j7  = p[ 4] & 0xff | (p[ 5] & 0xff)<<8 | (p[ 6] & 0xff)<<16 | (p[ 7] & 0xff)<<24,
			      j8  = p[ 8] & 0xff | (p[ 9] & 0xff)<<8 | (p[10] & 0xff)<<16 | (p[11] & 0xff)<<24,
			      j9  = p[12] & 0xff | (p[13] & 0xff)<<8 | (p[14] & 0xff)<<16 | (p[15] & 0xff)<<24,
			      j10 = c[ 8] & 0xff | (c[ 9] & 0xff)<<8 | (c[10] & 0xff)<<16 | (c[11] & 0xff)<<24,
			      j11 = k[16] & 0xff | (k[17] & 0xff)<<8 | (k[18] & 0xff)<<16 | (k[19] & 0xff)<<24,
			      j12 = k[20] & 0xff | (k[21] & 0xff)<<8 | (k[22] & 0xff)<<16 | (k[23] & 0xff)<<24,
			      j13 = k[24] & 0xff | (k[25] & 0xff)<<8 | (k[26] & 0xff)<<16 | (k[27] & 0xff)<<24,
			      j14 = k[28] & 0xff | (k[29] & 0xff)<<8 | (k[30] & 0xff)<<16 | (k[31] & 0xff)<<24,
			      j15 = c[12] & 0xff | (c[13] & 0xff)<<8 | (c[14] & 0xff)<<16 | (c[15] & 0xff)<<24;

			  var x0 = j0, x1 = j1, x2 = j2, x3 = j3, x4 = j4, x5 = j5, x6 = j6, x7 = j7,
			      x8 = j8, x9 = j9, x10 = j10, x11 = j11, x12 = j12, x13 = j13, x14 = j14,
			      x15 = j15, u;

			  for (var i = 0; i < 20; i += 2) {
			    u = x0 + x12 | 0;
			    x4 ^= u<<7 | u>>>(32-7);
			    u = x4 + x0 | 0;
			    x8 ^= u<<9 | u>>>(32-9);
			    u = x8 + x4 | 0;
			    x12 ^= u<<13 | u>>>(32-13);
			    u = x12 + x8 | 0;
			    x0 ^= u<<18 | u>>>(32-18);

			    u = x5 + x1 | 0;
			    x9 ^= u<<7 | u>>>(32-7);
			    u = x9 + x5 | 0;
			    x13 ^= u<<9 | u>>>(32-9);
			    u = x13 + x9 | 0;
			    x1 ^= u<<13 | u>>>(32-13);
			    u = x1 + x13 | 0;
			    x5 ^= u<<18 | u>>>(32-18);

			    u = x10 + x6 | 0;
			    x14 ^= u<<7 | u>>>(32-7);
			    u = x14 + x10 | 0;
			    x2 ^= u<<9 | u>>>(32-9);
			    u = x2 + x14 | 0;
			    x6 ^= u<<13 | u>>>(32-13);
			    u = x6 + x2 | 0;
			    x10 ^= u<<18 | u>>>(32-18);

			    u = x15 + x11 | 0;
			    x3 ^= u<<7 | u>>>(32-7);
			    u = x3 + x15 | 0;
			    x7 ^= u<<9 | u>>>(32-9);
			    u = x7 + x3 | 0;
			    x11 ^= u<<13 | u>>>(32-13);
			    u = x11 + x7 | 0;
			    x15 ^= u<<18 | u>>>(32-18);

			    u = x0 + x3 | 0;
			    x1 ^= u<<7 | u>>>(32-7);
			    u = x1 + x0 | 0;
			    x2 ^= u<<9 | u>>>(32-9);
			    u = x2 + x1 | 0;
			    x3 ^= u<<13 | u>>>(32-13);
			    u = x3 + x2 | 0;
			    x0 ^= u<<18 | u>>>(32-18);

			    u = x5 + x4 | 0;
			    x6 ^= u<<7 | u>>>(32-7);
			    u = x6 + x5 | 0;
			    x7 ^= u<<9 | u>>>(32-9);
			    u = x7 + x6 | 0;
			    x4 ^= u<<13 | u>>>(32-13);
			    u = x4 + x7 | 0;
			    x5 ^= u<<18 | u>>>(32-18);

			    u = x10 + x9 | 0;
			    x11 ^= u<<7 | u>>>(32-7);
			    u = x11 + x10 | 0;
			    x8 ^= u<<9 | u>>>(32-9);
			    u = x8 + x11 | 0;
			    x9 ^= u<<13 | u>>>(32-13);
			    u = x9 + x8 | 0;
			    x10 ^= u<<18 | u>>>(32-18);

			    u = x15 + x14 | 0;
			    x12 ^= u<<7 | u>>>(32-7);
			    u = x12 + x15 | 0;
			    x13 ^= u<<9 | u>>>(32-9);
			    u = x13 + x12 | 0;
			    x14 ^= u<<13 | u>>>(32-13);
			    u = x14 + x13 | 0;
			    x15 ^= u<<18 | u>>>(32-18);
			  }

			  o[ 0] = x0 >>>  0 & 0xff;
			  o[ 1] = x0 >>>  8 & 0xff;
			  o[ 2] = x0 >>> 16 & 0xff;
			  o[ 3] = x0 >>> 24 & 0xff;

			  o[ 4] = x5 >>>  0 & 0xff;
			  o[ 5] = x5 >>>  8 & 0xff;
			  o[ 6] = x5 >>> 16 & 0xff;
			  o[ 7] = x5 >>> 24 & 0xff;

			  o[ 8] = x10 >>>  0 & 0xff;
			  o[ 9] = x10 >>>  8 & 0xff;
			  o[10] = x10 >>> 16 & 0xff;
			  o[11] = x10 >>> 24 & 0xff;

			  o[12] = x15 >>>  0 & 0xff;
			  o[13] = x15 >>>  8 & 0xff;
			  o[14] = x15 >>> 16 & 0xff;
			  o[15] = x15 >>> 24 & 0xff;

			  o[16] = x6 >>>  0 & 0xff;
			  o[17] = x6 >>>  8 & 0xff;
			  o[18] = x6 >>> 16 & 0xff;
			  o[19] = x6 >>> 24 & 0xff;

			  o[20] = x7 >>>  0 & 0xff;
			  o[21] = x7 >>>  8 & 0xff;
			  o[22] = x7 >>> 16 & 0xff;
			  o[23] = x7 >>> 24 & 0xff;

			  o[24] = x8 >>>  0 & 0xff;
			  o[25] = x8 >>>  8 & 0xff;
			  o[26] = x8 >>> 16 & 0xff;
			  o[27] = x8 >>> 24 & 0xff;

			  o[28] = x9 >>>  0 & 0xff;
			  o[29] = x9 >>>  8 & 0xff;
			  o[30] = x9 >>> 16 & 0xff;
			  o[31] = x9 >>> 24 & 0xff;
			}

			function crypto_core_salsa20(out,inp,k,c) {
			  core_salsa20(out,inp,k,c);
			}

			function crypto_core_hsalsa20(out,inp,k,c) {
			  core_hsalsa20(out,inp,k,c);
			}

			var sigma = new Uint8Array([101, 120, 112, 97, 110, 100, 32, 51, 50, 45, 98, 121, 116, 101, 32, 107]);
			            // "expand 32-byte k"

			function crypto_stream_salsa20_xor(c,cpos,m,mpos,b,n,k) {
			  var z = new Uint8Array(16), x = new Uint8Array(64);
			  var u, i;
			  for (i = 0; i < 16; i++) z[i] = 0;
			  for (i = 0; i < 8; i++) z[i] = n[i];
			  while (b >= 64) {
			    crypto_core_salsa20(x,z,k,sigma);
			    for (i = 0; i < 64; i++) c[cpos+i] = m[mpos+i] ^ x[i];
			    u = 1;
			    for (i = 8; i < 16; i++) {
			      u = u + (z[i] & 0xff) | 0;
			      z[i] = u & 0xff;
			      u >>>= 8;
			    }
			    b -= 64;
			    cpos += 64;
			    mpos += 64;
			  }
			  if (b > 0) {
			    crypto_core_salsa20(x,z,k,sigma);
			    for (i = 0; i < b; i++) c[cpos+i] = m[mpos+i] ^ x[i];
			  }
			  return 0;
			}

			function crypto_stream_salsa20(c,cpos,b,n,k) {
			  var z = new Uint8Array(16), x = new Uint8Array(64);
			  var u, i;
			  for (i = 0; i < 16; i++) z[i] = 0;
			  for (i = 0; i < 8; i++) z[i] = n[i];
			  while (b >= 64) {
			    crypto_core_salsa20(x,z,k,sigma);
			    for (i = 0; i < 64; i++) c[cpos+i] = x[i];
			    u = 1;
			    for (i = 8; i < 16; i++) {
			      u = u + (z[i] & 0xff) | 0;
			      z[i] = u & 0xff;
			      u >>>= 8;
			    }
			    b -= 64;
			    cpos += 64;
			  }
			  if (b > 0) {
			    crypto_core_salsa20(x,z,k,sigma);
			    for (i = 0; i < b; i++) c[cpos+i] = x[i];
			  }
			  return 0;
			}

			function crypto_stream(c,cpos,d,n,k) {
			  var s = new Uint8Array(32);
			  crypto_core_hsalsa20(s,n,k,sigma);
			  var sn = new Uint8Array(8);
			  for (var i = 0; i < 8; i++) sn[i] = n[i+16];
			  return crypto_stream_salsa20(c,cpos,d,sn,s);
			}

			function crypto_stream_xor(c,cpos,m,mpos,d,n,k) {
			  var s = new Uint8Array(32);
			  crypto_core_hsalsa20(s,n,k,sigma);
			  var sn = new Uint8Array(8);
			  for (var i = 0; i < 8; i++) sn[i] = n[i+16];
			  return crypto_stream_salsa20_xor(c,cpos,m,mpos,d,sn,s);
			}

			/*
			* Port of Andrew Moon's Poly1305-donna-16. Public domain.
			* https://github.com/floodyberry/poly1305-donna
			*/

			var poly1305 = function(key) {
			  this.buffer = new Uint8Array(16);
			  this.r = new Uint16Array(10);
			  this.h = new Uint16Array(10);
			  this.pad = new Uint16Array(8);
			  this.leftover = 0;
			  this.fin = 0;

			  var t0, t1, t2, t3, t4, t5, t6, t7;

			  t0 = key[ 0] & 0xff | (key[ 1] & 0xff) << 8; this.r[0] = ( t0                     ) & 0x1fff;
			  t1 = key[ 2] & 0xff | (key[ 3] & 0xff) << 8; this.r[1] = ((t0 >>> 13) | (t1 <<  3)) & 0x1fff;
			  t2 = key[ 4] & 0xff | (key[ 5] & 0xff) << 8; this.r[2] = ((t1 >>> 10) | (t2 <<  6)) & 0x1f03;
			  t3 = key[ 6] & 0xff | (key[ 7] & 0xff) << 8; this.r[3] = ((t2 >>>  7) | (t3 <<  9)) & 0x1fff;
			  t4 = key[ 8] & 0xff | (key[ 9] & 0xff) << 8; this.r[4] = ((t3 >>>  4) | (t4 << 12)) & 0x00ff;
			  this.r[5] = ((t4 >>>  1)) & 0x1ffe;
			  t5 = key[10] & 0xff | (key[11] & 0xff) << 8; this.r[6] = ((t4 >>> 14) | (t5 <<  2)) & 0x1fff;
			  t6 = key[12] & 0xff | (key[13] & 0xff) << 8; this.r[7] = ((t5 >>> 11) | (t6 <<  5)) & 0x1f81;
			  t7 = key[14] & 0xff | (key[15] & 0xff) << 8; this.r[8] = ((t6 >>>  8) | (t7 <<  8)) & 0x1fff;
			  this.r[9] = ((t7 >>>  5)) & 0x007f;

			  this.pad[0] = key[16] & 0xff | (key[17] & 0xff) << 8;
			  this.pad[1] = key[18] & 0xff | (key[19] & 0xff) << 8;
			  this.pad[2] = key[20] & 0xff | (key[21] & 0xff) << 8;
			  this.pad[3] = key[22] & 0xff | (key[23] & 0xff) << 8;
			  this.pad[4] = key[24] & 0xff | (key[25] & 0xff) << 8;
			  this.pad[5] = key[26] & 0xff | (key[27] & 0xff) << 8;
			  this.pad[6] = key[28] & 0xff | (key[29] & 0xff) << 8;
			  this.pad[7] = key[30] & 0xff | (key[31] & 0xff) << 8;
			};

			poly1305.prototype.blocks = function(m, mpos, bytes) {
			  var hibit = this.fin ? 0 : (1 << 11);
			  var t0, t1, t2, t3, t4, t5, t6, t7, c;
			  var d0, d1, d2, d3, d4, d5, d6, d7, d8, d9;

			  var h0 = this.h[0],
			      h1 = this.h[1],
			      h2 = this.h[2],
			      h3 = this.h[3],
			      h4 = this.h[4],
			      h5 = this.h[5],
			      h6 = this.h[6],
			      h7 = this.h[7],
			      h8 = this.h[8],
			      h9 = this.h[9];

			  var r0 = this.r[0],
			      r1 = this.r[1],
			      r2 = this.r[2],
			      r3 = this.r[3],
			      r4 = this.r[4],
			      r5 = this.r[5],
			      r6 = this.r[6],
			      r7 = this.r[7],
			      r8 = this.r[8],
			      r9 = this.r[9];

			  while (bytes >= 16) {
			    t0 = m[mpos+ 0] & 0xff | (m[mpos+ 1] & 0xff) << 8; h0 += ( t0                     ) & 0x1fff;
			    t1 = m[mpos+ 2] & 0xff | (m[mpos+ 3] & 0xff) << 8; h1 += ((t0 >>> 13) | (t1 <<  3)) & 0x1fff;
			    t2 = m[mpos+ 4] & 0xff | (m[mpos+ 5] & 0xff) << 8; h2 += ((t1 >>> 10) | (t2 <<  6)) & 0x1fff;
			    t3 = m[mpos+ 6] & 0xff | (m[mpos+ 7] & 0xff) << 8; h3 += ((t2 >>>  7) | (t3 <<  9)) & 0x1fff;
			    t4 = m[mpos+ 8] & 0xff | (m[mpos+ 9] & 0xff) << 8; h4 += ((t3 >>>  4) | (t4 << 12)) & 0x1fff;
			    h5 += ((t4 >>>  1)) & 0x1fff;
			    t5 = m[mpos+10] & 0xff | (m[mpos+11] & 0xff) << 8; h6 += ((t4 >>> 14) | (t5 <<  2)) & 0x1fff;
			    t6 = m[mpos+12] & 0xff | (m[mpos+13] & 0xff) << 8; h7 += ((t5 >>> 11) | (t6 <<  5)) & 0x1fff;
			    t7 = m[mpos+14] & 0xff | (m[mpos+15] & 0xff) << 8; h8 += ((t6 >>>  8) | (t7 <<  8)) & 0x1fff;
			    h9 += ((t7 >>> 5)) | hibit;

			    c = 0;

			    d0 = c;
			    d0 += h0 * r0;
			    d0 += h1 * (5 * r9);
			    d0 += h2 * (5 * r8);
			    d0 += h3 * (5 * r7);
			    d0 += h4 * (5 * r6);
			    c = (d0 >>> 13); d0 &= 0x1fff;
			    d0 += h5 * (5 * r5);
			    d0 += h6 * (5 * r4);
			    d0 += h7 * (5 * r3);
			    d0 += h8 * (5 * r2);
			    d0 += h9 * (5 * r1);
			    c += (d0 >>> 13); d0 &= 0x1fff;

			    d1 = c;
			    d1 += h0 * r1;
			    d1 += h1 * r0;
			    d1 += h2 * (5 * r9);
			    d1 += h3 * (5 * r8);
			    d1 += h4 * (5 * r7);
			    c = (d1 >>> 13); d1 &= 0x1fff;
			    d1 += h5 * (5 * r6);
			    d1 += h6 * (5 * r5);
			    d1 += h7 * (5 * r4);
			    d1 += h8 * (5 * r3);
			    d1 += h9 * (5 * r2);
			    c += (d1 >>> 13); d1 &= 0x1fff;

			    d2 = c;
			    d2 += h0 * r2;
			    d2 += h1 * r1;
			    d2 += h2 * r0;
			    d2 += h3 * (5 * r9);
			    d2 += h4 * (5 * r8);
			    c = (d2 >>> 13); d2 &= 0x1fff;
			    d2 += h5 * (5 * r7);
			    d2 += h6 * (5 * r6);
			    d2 += h7 * (5 * r5);
			    d2 += h8 * (5 * r4);
			    d2 += h9 * (5 * r3);
			    c += (d2 >>> 13); d2 &= 0x1fff;

			    d3 = c;
			    d3 += h0 * r3;
			    d3 += h1 * r2;
			    d3 += h2 * r1;
			    d3 += h3 * r0;
			    d3 += h4 * (5 * r9);
			    c = (d3 >>> 13); d3 &= 0x1fff;
			    d3 += h5 * (5 * r8);
			    d3 += h6 * (5 * r7);
			    d3 += h7 * (5 * r6);
			    d3 += h8 * (5 * r5);
			    d3 += h9 * (5 * r4);
			    c += (d3 >>> 13); d3 &= 0x1fff;

			    d4 = c;
			    d4 += h0 * r4;
			    d4 += h1 * r3;
			    d4 += h2 * r2;
			    d4 += h3 * r1;
			    d4 += h4 * r0;
			    c = (d4 >>> 13); d4 &= 0x1fff;
			    d4 += h5 * (5 * r9);
			    d4 += h6 * (5 * r8);
			    d4 += h7 * (5 * r7);
			    d4 += h8 * (5 * r6);
			    d4 += h9 * (5 * r5);
			    c += (d4 >>> 13); d4 &= 0x1fff;

			    d5 = c;
			    d5 += h0 * r5;
			    d5 += h1 * r4;
			    d5 += h2 * r3;
			    d5 += h3 * r2;
			    d5 += h4 * r1;
			    c = (d5 >>> 13); d5 &= 0x1fff;
			    d5 += h5 * r0;
			    d5 += h6 * (5 * r9);
			    d5 += h7 * (5 * r8);
			    d5 += h8 * (5 * r7);
			    d5 += h9 * (5 * r6);
			    c += (d5 >>> 13); d5 &= 0x1fff;

			    d6 = c;
			    d6 += h0 * r6;
			    d6 += h1 * r5;
			    d6 += h2 * r4;
			    d6 += h3 * r3;
			    d6 += h4 * r2;
			    c = (d6 >>> 13); d6 &= 0x1fff;
			    d6 += h5 * r1;
			    d6 += h6 * r0;
			    d6 += h7 * (5 * r9);
			    d6 += h8 * (5 * r8);
			    d6 += h9 * (5 * r7);
			    c += (d6 >>> 13); d6 &= 0x1fff;

			    d7 = c;
			    d7 += h0 * r7;
			    d7 += h1 * r6;
			    d7 += h2 * r5;
			    d7 += h3 * r4;
			    d7 += h4 * r3;
			    c = (d7 >>> 13); d7 &= 0x1fff;
			    d7 += h5 * r2;
			    d7 += h6 * r1;
			    d7 += h7 * r0;
			    d7 += h8 * (5 * r9);
			    d7 += h9 * (5 * r8);
			    c += (d7 >>> 13); d7 &= 0x1fff;

			    d8 = c;
			    d8 += h0 * r8;
			    d8 += h1 * r7;
			    d8 += h2 * r6;
			    d8 += h3 * r5;
			    d8 += h4 * r4;
			    c = (d8 >>> 13); d8 &= 0x1fff;
			    d8 += h5 * r3;
			    d8 += h6 * r2;
			    d8 += h7 * r1;
			    d8 += h8 * r0;
			    d8 += h9 * (5 * r9);
			    c += (d8 >>> 13); d8 &= 0x1fff;

			    d9 = c;
			    d9 += h0 * r9;
			    d9 += h1 * r8;
			    d9 += h2 * r7;
			    d9 += h3 * r6;
			    d9 += h4 * r5;
			    c = (d9 >>> 13); d9 &= 0x1fff;
			    d9 += h5 * r4;
			    d9 += h6 * r3;
			    d9 += h7 * r2;
			    d9 += h8 * r1;
			    d9 += h9 * r0;
			    c += (d9 >>> 13); d9 &= 0x1fff;

			    c = (((c << 2) + c)) | 0;
			    c = (c + d0) | 0;
			    d0 = c & 0x1fff;
			    c = (c >>> 13);
			    d1 += c;

			    h0 = d0;
			    h1 = d1;
			    h2 = d2;
			    h3 = d3;
			    h4 = d4;
			    h5 = d5;
			    h6 = d6;
			    h7 = d7;
			    h8 = d8;
			    h9 = d9;

			    mpos += 16;
			    bytes -= 16;
			  }
			  this.h[0] = h0;
			  this.h[1] = h1;
			  this.h[2] = h2;
			  this.h[3] = h3;
			  this.h[4] = h4;
			  this.h[5] = h5;
			  this.h[6] = h6;
			  this.h[7] = h7;
			  this.h[8] = h8;
			  this.h[9] = h9;
			};

			poly1305.prototype.finish = function(mac, macpos) {
			  var g = new Uint16Array(10);
			  var c, mask, f, i;

			  if (this.leftover) {
			    i = this.leftover;
			    this.buffer[i++] = 1;
			    for (; i < 16; i++) this.buffer[i] = 0;
			    this.fin = 1;
			    this.blocks(this.buffer, 0, 16);
			  }

			  c = this.h[1] >>> 13;
			  this.h[1] &= 0x1fff;
			  for (i = 2; i < 10; i++) {
			    this.h[i] += c;
			    c = this.h[i] >>> 13;
			    this.h[i] &= 0x1fff;
			  }
			  this.h[0] += (c * 5);
			  c = this.h[0] >>> 13;
			  this.h[0] &= 0x1fff;
			  this.h[1] += c;
			  c = this.h[1] >>> 13;
			  this.h[1] &= 0x1fff;
			  this.h[2] += c;

			  g[0] = this.h[0] + 5;
			  c = g[0] >>> 13;
			  g[0] &= 0x1fff;
			  for (i = 1; i < 10; i++) {
			    g[i] = this.h[i] + c;
			    c = g[i] >>> 13;
			    g[i] &= 0x1fff;
			  }
			  g[9] -= (1 << 13);

			  mask = (c ^ 1) - 1;
			  for (i = 0; i < 10; i++) g[i] &= mask;
			  mask = ~mask;
			  for (i = 0; i < 10; i++) this.h[i] = (this.h[i] & mask) | g[i];

			  this.h[0] = ((this.h[0]       ) | (this.h[1] << 13)                    ) & 0xffff;
			  this.h[1] = ((this.h[1] >>>  3) | (this.h[2] << 10)                    ) & 0xffff;
			  this.h[2] = ((this.h[2] >>>  6) | (this.h[3] <<  7)                    ) & 0xffff;
			  this.h[3] = ((this.h[3] >>>  9) | (this.h[4] <<  4)                    ) & 0xffff;
			  this.h[4] = ((this.h[4] >>> 12) | (this.h[5] <<  1) | (this.h[6] << 14)) & 0xffff;
			  this.h[5] = ((this.h[6] >>>  2) | (this.h[7] << 11)                    ) & 0xffff;
			  this.h[6] = ((this.h[7] >>>  5) | (this.h[8] <<  8)                    ) & 0xffff;
			  this.h[7] = ((this.h[8] >>>  8) | (this.h[9] <<  5)                    ) & 0xffff;

			  f = this.h[0] + this.pad[0];
			  this.h[0] = f & 0xffff;
			  for (i = 1; i < 8; i++) {
			    f = (((this.h[i] + this.pad[i]) | 0) + (f >>> 16)) | 0;
			    this.h[i] = f & 0xffff;
			  }

			  mac[macpos+ 0] = (this.h[0] >>> 0) & 0xff;
			  mac[macpos+ 1] = (this.h[0] >>> 8) & 0xff;
			  mac[macpos+ 2] = (this.h[1] >>> 0) & 0xff;
			  mac[macpos+ 3] = (this.h[1] >>> 8) & 0xff;
			  mac[macpos+ 4] = (this.h[2] >>> 0) & 0xff;
			  mac[macpos+ 5] = (this.h[2] >>> 8) & 0xff;
			  mac[macpos+ 6] = (this.h[3] >>> 0) & 0xff;
			  mac[macpos+ 7] = (this.h[3] >>> 8) & 0xff;
			  mac[macpos+ 8] = (this.h[4] >>> 0) & 0xff;
			  mac[macpos+ 9] = (this.h[4] >>> 8) & 0xff;
			  mac[macpos+10] = (this.h[5] >>> 0) & 0xff;
			  mac[macpos+11] = (this.h[5] >>> 8) & 0xff;
			  mac[macpos+12] = (this.h[6] >>> 0) & 0xff;
			  mac[macpos+13] = (this.h[6] >>> 8) & 0xff;
			  mac[macpos+14] = (this.h[7] >>> 0) & 0xff;
			  mac[macpos+15] = (this.h[7] >>> 8) & 0xff;
			};

			poly1305.prototype.update = function(m, mpos, bytes) {
			  var i, want;

			  if (this.leftover) {
			    want = (16 - this.leftover);
			    if (want > bytes)
			      want = bytes;
			    for (i = 0; i < want; i++)
			      this.buffer[this.leftover + i] = m[mpos+i];
			    bytes -= want;
			    mpos += want;
			    this.leftover += want;
			    if (this.leftover < 16)
			      return;
			    this.blocks(this.buffer, 0, 16);
			    this.leftover = 0;
			  }

			  if (bytes >= 16) {
			    want = bytes - (bytes % 16);
			    this.blocks(m, mpos, want);
			    mpos += want;
			    bytes -= want;
			  }

			  if (bytes) {
			    for (i = 0; i < bytes; i++)
			      this.buffer[this.leftover + i] = m[mpos+i];
			    this.leftover += bytes;
			  }
			};

			function crypto_onetimeauth(out, outpos, m, mpos, n, k) {
			  var s = new poly1305(k);
			  s.update(m, mpos, n);
			  s.finish(out, outpos);
			  return 0;
			}

			function crypto_onetimeauth_verify(h, hpos, m, mpos, n, k) {
			  var x = new Uint8Array(16);
			  crypto_onetimeauth(x,0,m,mpos,n,k);
			  return crypto_verify_16(h,hpos,x,0);
			}

			function crypto_secretbox(c,m,d,n,k) {
			  var i;
			  if (d < 32) return -1;
			  crypto_stream_xor(c,0,m,0,d,n,k);
			  crypto_onetimeauth(c, 16, c, 32, d - 32, c);
			  for (i = 0; i < 16; i++) c[i] = 0;
			  return 0;
			}

			function crypto_secretbox_open(m,c,d,n,k) {
			  var i;
			  var x = new Uint8Array(32);
			  if (d < 32) return -1;
			  crypto_stream(x,0,32,n,k);
			  if (crypto_onetimeauth_verify(c, 16,c, 32,d - 32,x) !== 0) return -1;
			  crypto_stream_xor(m,0,c,0,d,n,k);
			  for (i = 0; i < 32; i++) m[i] = 0;
			  return 0;
			}

			function set25519(r, a) {
			  var i;
			  for (i = 0; i < 16; i++) r[i] = a[i]|0;
			}

			function car25519(o) {
			  var i, v, c = 1;
			  for (i = 0; i < 16; i++) {
			    v = o[i] + c + 65535;
			    c = Math.floor(v / 65536);
			    o[i] = v - c * 65536;
			  }
			  o[0] += c-1 + 37 * (c-1);
			}

			function sel25519(p, q, b) {
			  var t, c = ~(b-1);
			  for (var i = 0; i < 16; i++) {
			    t = c & (p[i] ^ q[i]);
			    p[i] ^= t;
			    q[i] ^= t;
			  }
			}

			function pack25519(o, n) {
			  var i, j, b;
			  var m = gf(), t = gf();
			  for (i = 0; i < 16; i++) t[i] = n[i];
			  car25519(t);
			  car25519(t);
			  car25519(t);
			  for (j = 0; j < 2; j++) {
			    m[0] = t[0] - 0xffed;
			    for (i = 1; i < 15; i++) {
			      m[i] = t[i] - 0xffff - ((m[i-1]>>16) & 1);
			      m[i-1] &= 0xffff;
			    }
			    m[15] = t[15] - 0x7fff - ((m[14]>>16) & 1);
			    b = (m[15]>>16) & 1;
			    m[14] &= 0xffff;
			    sel25519(t, m, 1-b);
			  }
			  for (i = 0; i < 16; i++) {
			    o[2*i] = t[i] & 0xff;
			    o[2*i+1] = t[i]>>8;
			  }
			}

			function neq25519(a, b) {
			  var c = new Uint8Array(32), d = new Uint8Array(32);
			  pack25519(c, a);
			  pack25519(d, b);
			  return crypto_verify_32(c, 0, d, 0);
			}

			function par25519(a) {
			  var d = new Uint8Array(32);
			  pack25519(d, a);
			  return d[0] & 1;
			}

			function unpack25519(o, n) {
			  var i;
			  for (i = 0; i < 16; i++) o[i] = n[2*i] + (n[2*i+1] << 8);
			  o[15] &= 0x7fff;
			}

			function A(o, a, b) {
			  for (var i = 0; i < 16; i++) o[i] = a[i] + b[i];
			}

			function Z(o, a, b) {
			  for (var i = 0; i < 16; i++) o[i] = a[i] - b[i];
			}

			function M(o, a, b) {
			  var v, c,
			     t0 = 0,  t1 = 0,  t2 = 0,  t3 = 0,  t4 = 0,  t5 = 0,  t6 = 0,  t7 = 0,
			     t8 = 0,  t9 = 0, t10 = 0, t11 = 0, t12 = 0, t13 = 0, t14 = 0, t15 = 0,
			    t16 = 0, t17 = 0, t18 = 0, t19 = 0, t20 = 0, t21 = 0, t22 = 0, t23 = 0,
			    t24 = 0, t25 = 0, t26 = 0, t27 = 0, t28 = 0, t29 = 0, t30 = 0,
			    b0 = b[0],
			    b1 = b[1],
			    b2 = b[2],
			    b3 = b[3],
			    b4 = b[4],
			    b5 = b[5],
			    b6 = b[6],
			    b7 = b[7],
			    b8 = b[8],
			    b9 = b[9],
			    b10 = b[10],
			    b11 = b[11],
			    b12 = b[12],
			    b13 = b[13],
			    b14 = b[14],
			    b15 = b[15];

			  v = a[0];
			  t0 += v * b0;
			  t1 += v * b1;
			  t2 += v * b2;
			  t3 += v * b3;
			  t4 += v * b4;
			  t5 += v * b5;
			  t6 += v * b6;
			  t7 += v * b7;
			  t8 += v * b8;
			  t9 += v * b9;
			  t10 += v * b10;
			  t11 += v * b11;
			  t12 += v * b12;
			  t13 += v * b13;
			  t14 += v * b14;
			  t15 += v * b15;
			  v = a[1];
			  t1 += v * b0;
			  t2 += v * b1;
			  t3 += v * b2;
			  t4 += v * b3;
			  t5 += v * b4;
			  t6 += v * b5;
			  t7 += v * b6;
			  t8 += v * b7;
			  t9 += v * b8;
			  t10 += v * b9;
			  t11 += v * b10;
			  t12 += v * b11;
			  t13 += v * b12;
			  t14 += v * b13;
			  t15 += v * b14;
			  t16 += v * b15;
			  v = a[2];
			  t2 += v * b0;
			  t3 += v * b1;
			  t4 += v * b2;
			  t5 += v * b3;
			  t6 += v * b4;
			  t7 += v * b5;
			  t8 += v * b6;
			  t9 += v * b7;
			  t10 += v * b8;
			  t11 += v * b9;
			  t12 += v * b10;
			  t13 += v * b11;
			  t14 += v * b12;
			  t15 += v * b13;
			  t16 += v * b14;
			  t17 += v * b15;
			  v = a[3];
			  t3 += v * b0;
			  t4 += v * b1;
			  t5 += v * b2;
			  t6 += v * b3;
			  t7 += v * b4;
			  t8 += v * b5;
			  t9 += v * b6;
			  t10 += v * b7;
			  t11 += v * b8;
			  t12 += v * b9;
			  t13 += v * b10;
			  t14 += v * b11;
			  t15 += v * b12;
			  t16 += v * b13;
			  t17 += v * b14;
			  t18 += v * b15;
			  v = a[4];
			  t4 += v * b0;
			  t5 += v * b1;
			  t6 += v * b2;
			  t7 += v * b3;
			  t8 += v * b4;
			  t9 += v * b5;
			  t10 += v * b6;
			  t11 += v * b7;
			  t12 += v * b8;
			  t13 += v * b9;
			  t14 += v * b10;
			  t15 += v * b11;
			  t16 += v * b12;
			  t17 += v * b13;
			  t18 += v * b14;
			  t19 += v * b15;
			  v = a[5];
			  t5 += v * b0;
			  t6 += v * b1;
			  t7 += v * b2;
			  t8 += v * b3;
			  t9 += v * b4;
			  t10 += v * b5;
			  t11 += v * b6;
			  t12 += v * b7;
			  t13 += v * b8;
			  t14 += v * b9;
			  t15 += v * b10;
			  t16 += v * b11;
			  t17 += v * b12;
			  t18 += v * b13;
			  t19 += v * b14;
			  t20 += v * b15;
			  v = a[6];
			  t6 += v * b0;
			  t7 += v * b1;
			  t8 += v * b2;
			  t9 += v * b3;
			  t10 += v * b4;
			  t11 += v * b5;
			  t12 += v * b6;
			  t13 += v * b7;
			  t14 += v * b8;
			  t15 += v * b9;
			  t16 += v * b10;
			  t17 += v * b11;
			  t18 += v * b12;
			  t19 += v * b13;
			  t20 += v * b14;
			  t21 += v * b15;
			  v = a[7];
			  t7 += v * b0;
			  t8 += v * b1;
			  t9 += v * b2;
			  t10 += v * b3;
			  t11 += v * b4;
			  t12 += v * b5;
			  t13 += v * b6;
			  t14 += v * b7;
			  t15 += v * b8;
			  t16 += v * b9;
			  t17 += v * b10;
			  t18 += v * b11;
			  t19 += v * b12;
			  t20 += v * b13;
			  t21 += v * b14;
			  t22 += v * b15;
			  v = a[8];
			  t8 += v * b0;
			  t9 += v * b1;
			  t10 += v * b2;
			  t11 += v * b3;
			  t12 += v * b4;
			  t13 += v * b5;
			  t14 += v * b6;
			  t15 += v * b7;
			  t16 += v * b8;
			  t17 += v * b9;
			  t18 += v * b10;
			  t19 += v * b11;
			  t20 += v * b12;
			  t21 += v * b13;
			  t22 += v * b14;
			  t23 += v * b15;
			  v = a[9];
			  t9 += v * b0;
			  t10 += v * b1;
			  t11 += v * b2;
			  t12 += v * b3;
			  t13 += v * b4;
			  t14 += v * b5;
			  t15 += v * b6;
			  t16 += v * b7;
			  t17 += v * b8;
			  t18 += v * b9;
			  t19 += v * b10;
			  t20 += v * b11;
			  t21 += v * b12;
			  t22 += v * b13;
			  t23 += v * b14;
			  t24 += v * b15;
			  v = a[10];
			  t10 += v * b0;
			  t11 += v * b1;
			  t12 += v * b2;
			  t13 += v * b3;
			  t14 += v * b4;
			  t15 += v * b5;
			  t16 += v * b6;
			  t17 += v * b7;
			  t18 += v * b8;
			  t19 += v * b9;
			  t20 += v * b10;
			  t21 += v * b11;
			  t22 += v * b12;
			  t23 += v * b13;
			  t24 += v * b14;
			  t25 += v * b15;
			  v = a[11];
			  t11 += v * b0;
			  t12 += v * b1;
			  t13 += v * b2;
			  t14 += v * b3;
			  t15 += v * b4;
			  t16 += v * b5;
			  t17 += v * b6;
			  t18 += v * b7;
			  t19 += v * b8;
			  t20 += v * b9;
			  t21 += v * b10;
			  t22 += v * b11;
			  t23 += v * b12;
			  t24 += v * b13;
			  t25 += v * b14;
			  t26 += v * b15;
			  v = a[12];
			  t12 += v * b0;
			  t13 += v * b1;
			  t14 += v * b2;
			  t15 += v * b3;
			  t16 += v * b4;
			  t17 += v * b5;
			  t18 += v * b6;
			  t19 += v * b7;
			  t20 += v * b8;
			  t21 += v * b9;
			  t22 += v * b10;
			  t23 += v * b11;
			  t24 += v * b12;
			  t25 += v * b13;
			  t26 += v * b14;
			  t27 += v * b15;
			  v = a[13];
			  t13 += v * b0;
			  t14 += v * b1;
			  t15 += v * b2;
			  t16 += v * b3;
			  t17 += v * b4;
			  t18 += v * b5;
			  t19 += v * b6;
			  t20 += v * b7;
			  t21 += v * b8;
			  t22 += v * b9;
			  t23 += v * b10;
			  t24 += v * b11;
			  t25 += v * b12;
			  t26 += v * b13;
			  t27 += v * b14;
			  t28 += v * b15;
			  v = a[14];
			  t14 += v * b0;
			  t15 += v * b1;
			  t16 += v * b2;
			  t17 += v * b3;
			  t18 += v * b4;
			  t19 += v * b5;
			  t20 += v * b6;
			  t21 += v * b7;
			  t22 += v * b8;
			  t23 += v * b9;
			  t24 += v * b10;
			  t25 += v * b11;
			  t26 += v * b12;
			  t27 += v * b13;
			  t28 += v * b14;
			  t29 += v * b15;
			  v = a[15];
			  t15 += v * b0;
			  t16 += v * b1;
			  t17 += v * b2;
			  t18 += v * b3;
			  t19 += v * b4;
			  t20 += v * b5;
			  t21 += v * b6;
			  t22 += v * b7;
			  t23 += v * b8;
			  t24 += v * b9;
			  t25 += v * b10;
			  t26 += v * b11;
			  t27 += v * b12;
			  t28 += v * b13;
			  t29 += v * b14;
			  t30 += v * b15;

			  t0  += 38 * t16;
			  t1  += 38 * t17;
			  t2  += 38 * t18;
			  t3  += 38 * t19;
			  t4  += 38 * t20;
			  t5  += 38 * t21;
			  t6  += 38 * t22;
			  t7  += 38 * t23;
			  t8  += 38 * t24;
			  t9  += 38 * t25;
			  t10 += 38 * t26;
			  t11 += 38 * t27;
			  t12 += 38 * t28;
			  t13 += 38 * t29;
			  t14 += 38 * t30;
			  // t15 left as is

			  // first car
			  c = 1;
			  v =  t0 + c + 65535; c = Math.floor(v / 65536);  t0 = v - c * 65536;
			  v =  t1 + c + 65535; c = Math.floor(v / 65536);  t1 = v - c * 65536;
			  v =  t2 + c + 65535; c = Math.floor(v / 65536);  t2 = v - c * 65536;
			  v =  t3 + c + 65535; c = Math.floor(v / 65536);  t3 = v - c * 65536;
			  v =  t4 + c + 65535; c = Math.floor(v / 65536);  t4 = v - c * 65536;
			  v =  t5 + c + 65535; c = Math.floor(v / 65536);  t5 = v - c * 65536;
			  v =  t6 + c + 65535; c = Math.floor(v / 65536);  t6 = v - c * 65536;
			  v =  t7 + c + 65535; c = Math.floor(v / 65536);  t7 = v - c * 65536;
			  v =  t8 + c + 65535; c = Math.floor(v / 65536);  t8 = v - c * 65536;
			  v =  t9 + c + 65535; c = Math.floor(v / 65536);  t9 = v - c * 65536;
			  v = t10 + c + 65535; c = Math.floor(v / 65536); t10 = v - c * 65536;
			  v = t11 + c + 65535; c = Math.floor(v / 65536); t11 = v - c * 65536;
			  v = t12 + c + 65535; c = Math.floor(v / 65536); t12 = v - c * 65536;
			  v = t13 + c + 65535; c = Math.floor(v / 65536); t13 = v - c * 65536;
			  v = t14 + c + 65535; c = Math.floor(v / 65536); t14 = v - c * 65536;
			  v = t15 + c + 65535; c = Math.floor(v / 65536); t15 = v - c * 65536;
			  t0 += c-1 + 37 * (c-1);

			  // second car
			  c = 1;
			  v =  t0 + c + 65535; c = Math.floor(v / 65536);  t0 = v - c * 65536;
			  v =  t1 + c + 65535; c = Math.floor(v / 65536);  t1 = v - c * 65536;
			  v =  t2 + c + 65535; c = Math.floor(v / 65536);  t2 = v - c * 65536;
			  v =  t3 + c + 65535; c = Math.floor(v / 65536);  t3 = v - c * 65536;
			  v =  t4 + c + 65535; c = Math.floor(v / 65536);  t4 = v - c * 65536;
			  v =  t5 + c + 65535; c = Math.floor(v / 65536);  t5 = v - c * 65536;
			  v =  t6 + c + 65535; c = Math.floor(v / 65536);  t6 = v - c * 65536;
			  v =  t7 + c + 65535; c = Math.floor(v / 65536);  t7 = v - c * 65536;
			  v =  t8 + c + 65535; c = Math.floor(v / 65536);  t8 = v - c * 65536;
			  v =  t9 + c + 65535; c = Math.floor(v / 65536);  t9 = v - c * 65536;
			  v = t10 + c + 65535; c = Math.floor(v / 65536); t10 = v - c * 65536;
			  v = t11 + c + 65535; c = Math.floor(v / 65536); t11 = v - c * 65536;
			  v = t12 + c + 65535; c = Math.floor(v / 65536); t12 = v - c * 65536;
			  v = t13 + c + 65535; c = Math.floor(v / 65536); t13 = v - c * 65536;
			  v = t14 + c + 65535; c = Math.floor(v / 65536); t14 = v - c * 65536;
			  v = t15 + c + 65535; c = Math.floor(v / 65536); t15 = v - c * 65536;
			  t0 += c-1 + 37 * (c-1);

			  o[ 0] = t0;
			  o[ 1] = t1;
			  o[ 2] = t2;
			  o[ 3] = t3;
			  o[ 4] = t4;
			  o[ 5] = t5;
			  o[ 6] = t6;
			  o[ 7] = t7;
			  o[ 8] = t8;
			  o[ 9] = t9;
			  o[10] = t10;
			  o[11] = t11;
			  o[12] = t12;
			  o[13] = t13;
			  o[14] = t14;
			  o[15] = t15;
			}

			function S(o, a) {
			  M(o, a, a);
			}

			function inv25519(o, i) {
			  var c = gf();
			  var a;
			  for (a = 0; a < 16; a++) c[a] = i[a];
			  for (a = 253; a >= 0; a--) {
			    S(c, c);
			    if(a !== 2 && a !== 4) M(c, c, i);
			  }
			  for (a = 0; a < 16; a++) o[a] = c[a];
			}

			function pow2523(o, i) {
			  var c = gf();
			  var a;
			  for (a = 0; a < 16; a++) c[a] = i[a];
			  for (a = 250; a >= 0; a--) {
			      S(c, c);
			      if(a !== 1) M(c, c, i);
			  }
			  for (a = 0; a < 16; a++) o[a] = c[a];
			}

			function crypto_scalarmult(q, n, p) {
			  var z = new Uint8Array(32);
			  var x = new Float64Array(80), r, i;
			  var a = gf(), b = gf(), c = gf(),
			      d = gf(), e = gf(), f = gf();
			  for (i = 0; i < 31; i++) z[i] = n[i];
			  z[31]=(n[31]&127)|64;
			  z[0]&=248;
			  unpack25519(x,p);
			  for (i = 0; i < 16; i++) {
			    b[i]=x[i];
			    d[i]=a[i]=c[i]=0;
			  }
			  a[0]=d[0]=1;
			  for (i=254; i>=0; --i) {
			    r=(z[i>>>3]>>>(i&7))&1;
			    sel25519(a,b,r);
			    sel25519(c,d,r);
			    A(e,a,c);
			    Z(a,a,c);
			    A(c,b,d);
			    Z(b,b,d);
			    S(d,e);
			    S(f,a);
			    M(a,c,a);
			    M(c,b,e);
			    A(e,a,c);
			    Z(a,a,c);
			    S(b,a);
			    Z(c,d,f);
			    M(a,c,_121665);
			    A(a,a,d);
			    M(c,c,a);
			    M(a,d,f);
			    M(d,b,x);
			    S(b,e);
			    sel25519(a,b,r);
			    sel25519(c,d,r);
			  }
			  for (i = 0; i < 16; i++) {
			    x[i+16]=a[i];
			    x[i+32]=c[i];
			    x[i+48]=b[i];
			    x[i+64]=d[i];
			  }
			  var x32 = x.subarray(32);
			  var x16 = x.subarray(16);
			  inv25519(x32,x32);
			  M(x16,x16,x32);
			  pack25519(q,x16);
			  return 0;
			}

			function crypto_scalarmult_base(q, n) {
			  return crypto_scalarmult(q, n, _9);
			}

			function crypto_box_keypair(y, x) {
			  randombytes(x, 32);
			  return crypto_scalarmult_base(y, x);
			}

			function crypto_box_beforenm(k, y, x) {
			  var s = new Uint8Array(32);
			  crypto_scalarmult(s, x, y);
			  return crypto_core_hsalsa20(k, _0, s, sigma);
			}

			var crypto_box_afternm = crypto_secretbox;
			var crypto_box_open_afternm = crypto_secretbox_open;

			function crypto_box(c, m, d, n, y, x) {
			  var k = new Uint8Array(32);
			  crypto_box_beforenm(k, y, x);
			  return crypto_box_afternm(c, m, d, n, k);
			}

			function crypto_box_open(m, c, d, n, y, x) {
			  var k = new Uint8Array(32);
			  crypto_box_beforenm(k, y, x);
			  return crypto_box_open_afternm(m, c, d, n, k);
			}

			var K = [
			  0x428a2f98, 0xd728ae22, 0x71374491, 0x23ef65cd,
			  0xb5c0fbcf, 0xec4d3b2f, 0xe9b5dba5, 0x8189dbbc,
			  0x3956c25b, 0xf348b538, 0x59f111f1, 0xb605d019,
			  0x923f82a4, 0xaf194f9b, 0xab1c5ed5, 0xda6d8118,
			  0xd807aa98, 0xa3030242, 0x12835b01, 0x45706fbe,
			  0x243185be, 0x4ee4b28c, 0x550c7dc3, 0xd5ffb4e2,
			  0x72be5d74, 0xf27b896f, 0x80deb1fe, 0x3b1696b1,
			  0x9bdc06a7, 0x25c71235, 0xc19bf174, 0xcf692694,
			  0xe49b69c1, 0x9ef14ad2, 0xefbe4786, 0x384f25e3,
			  0x0fc19dc6, 0x8b8cd5b5, 0x240ca1cc, 0x77ac9c65,
			  0x2de92c6f, 0x592b0275, 0x4a7484aa, 0x6ea6e483,
			  0x5cb0a9dc, 0xbd41fbd4, 0x76f988da, 0x831153b5,
			  0x983e5152, 0xee66dfab, 0xa831c66d, 0x2db43210,
			  0xb00327c8, 0x98fb213f, 0xbf597fc7, 0xbeef0ee4,
			  0xc6e00bf3, 0x3da88fc2, 0xd5a79147, 0x930aa725,
			  0x06ca6351, 0xe003826f, 0x14292967, 0x0a0e6e70,
			  0x27b70a85, 0x46d22ffc, 0x2e1b2138, 0x5c26c926,
			  0x4d2c6dfc, 0x5ac42aed, 0x53380d13, 0x9d95b3df,
			  0x650a7354, 0x8baf63de, 0x766a0abb, 0x3c77b2a8,
			  0x81c2c92e, 0x47edaee6, 0x92722c85, 0x1482353b,
			  0xa2bfe8a1, 0x4cf10364, 0xa81a664b, 0xbc423001,
			  0xc24b8b70, 0xd0f89791, 0xc76c51a3, 0x0654be30,
			  0xd192e819, 0xd6ef5218, 0xd6990624, 0x5565a910,
			  0xf40e3585, 0x5771202a, 0x106aa070, 0x32bbd1b8,
			  0x19a4c116, 0xb8d2d0c8, 0x1e376c08, 0x5141ab53,
			  0x2748774c, 0xdf8eeb99, 0x34b0bcb5, 0xe19b48a8,
			  0x391c0cb3, 0xc5c95a63, 0x4ed8aa4a, 0xe3418acb,
			  0x5b9cca4f, 0x7763e373, 0x682e6ff3, 0xd6b2b8a3,
			  0x748f82ee, 0x5defb2fc, 0x78a5636f, 0x43172f60,
			  0x84c87814, 0xa1f0ab72, 0x8cc70208, 0x1a6439ec,
			  0x90befffa, 0x23631e28, 0xa4506ceb, 0xde82bde9,
			  0xbef9a3f7, 0xb2c67915, 0xc67178f2, 0xe372532b,
			  0xca273ece, 0xea26619c, 0xd186b8c7, 0x21c0c207,
			  0xeada7dd6, 0xcde0eb1e, 0xf57d4f7f, 0xee6ed178,
			  0x06f067aa, 0x72176fba, 0x0a637dc5, 0xa2c898a6,
			  0x113f9804, 0xbef90dae, 0x1b710b35, 0x131c471b,
			  0x28db77f5, 0x23047d84, 0x32caab7b, 0x40c72493,
			  0x3c9ebe0a, 0x15c9bebc, 0x431d67c4, 0x9c100d4c,
			  0x4cc5d4be, 0xcb3e42b6, 0x597f299c, 0xfc657e2a,
			  0x5fcb6fab, 0x3ad6faec, 0x6c44198c, 0x4a475817
			];

			function crypto_hashblocks_hl(hh, hl, m, n) {
			  var wh = new Int32Array(16), wl = new Int32Array(16),
			      bh0, bh1, bh2, bh3, bh4, bh5, bh6, bh7,
			      bl0, bl1, bl2, bl3, bl4, bl5, bl6, bl7,
			      th, tl, i, j, h, l, a, b, c, d;

			  var ah0 = hh[0],
			      ah1 = hh[1],
			      ah2 = hh[2],
			      ah3 = hh[3],
			      ah4 = hh[4],
			      ah5 = hh[5],
			      ah6 = hh[6],
			      ah7 = hh[7],

			      al0 = hl[0],
			      al1 = hl[1],
			      al2 = hl[2],
			      al3 = hl[3],
			      al4 = hl[4],
			      al5 = hl[5],
			      al6 = hl[6],
			      al7 = hl[7];

			  var pos = 0;
			  while (n >= 128) {
			    for (i = 0; i < 16; i++) {
			      j = 8 * i + pos;
			      wh[i] = (m[j+0] << 24) | (m[j+1] << 16) | (m[j+2] << 8) | m[j+3];
			      wl[i] = (m[j+4] << 24) | (m[j+5] << 16) | (m[j+6] << 8) | m[j+7];
			    }
			    for (i = 0; i < 80; i++) {
			      bh0 = ah0;
			      bh1 = ah1;
			      bh2 = ah2;
			      bh3 = ah3;
			      bh4 = ah4;
			      bh5 = ah5;
			      bh6 = ah6;
			      bh7 = ah7;

			      bl0 = al0;
			      bl1 = al1;
			      bl2 = al2;
			      bl3 = al3;
			      bl4 = al4;
			      bl5 = al5;
			      bl6 = al6;
			      bl7 = al7;

			      // add
			      h = ah7;
			      l = al7;

			      a = l & 0xffff; b = l >>> 16;
			      c = h & 0xffff; d = h >>> 16;

			      // Sigma1
			      h = ((ah4 >>> 14) | (al4 << (32-14))) ^ ((ah4 >>> 18) | (al4 << (32-18))) ^ ((al4 >>> (41-32)) | (ah4 << (32-(41-32))));
			      l = ((al4 >>> 14) | (ah4 << (32-14))) ^ ((al4 >>> 18) | (ah4 << (32-18))) ^ ((ah4 >>> (41-32)) | (al4 << (32-(41-32))));

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      // Ch
			      h = (ah4 & ah5) ^ (~ah4 & ah6);
			      l = (al4 & al5) ^ (~al4 & al6);

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      // K
			      h = K[i*2];
			      l = K[i*2+1];

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      // w
			      h = wh[i%16];
			      l = wl[i%16];

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      b += a >>> 16;
			      c += b >>> 16;
			      d += c >>> 16;

			      th = c & 0xffff | d << 16;
			      tl = a & 0xffff | b << 16;

			      // add
			      h = th;
			      l = tl;

			      a = l & 0xffff; b = l >>> 16;
			      c = h & 0xffff; d = h >>> 16;

			      // Sigma0
			      h = ((ah0 >>> 28) | (al0 << (32-28))) ^ ((al0 >>> (34-32)) | (ah0 << (32-(34-32)))) ^ ((al0 >>> (39-32)) | (ah0 << (32-(39-32))));
			      l = ((al0 >>> 28) | (ah0 << (32-28))) ^ ((ah0 >>> (34-32)) | (al0 << (32-(34-32)))) ^ ((ah0 >>> (39-32)) | (al0 << (32-(39-32))));

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      // Maj
			      h = (ah0 & ah1) ^ (ah0 & ah2) ^ (ah1 & ah2);
			      l = (al0 & al1) ^ (al0 & al2) ^ (al1 & al2);

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      b += a >>> 16;
			      c += b >>> 16;
			      d += c >>> 16;

			      bh7 = (c & 0xffff) | (d << 16);
			      bl7 = (a & 0xffff) | (b << 16);

			      // add
			      h = bh3;
			      l = bl3;

			      a = l & 0xffff; b = l >>> 16;
			      c = h & 0xffff; d = h >>> 16;

			      h = th;
			      l = tl;

			      a += l & 0xffff; b += l >>> 16;
			      c += h & 0xffff; d += h >>> 16;

			      b += a >>> 16;
			      c += b >>> 16;
			      d += c >>> 16;

			      bh3 = (c & 0xffff) | (d << 16);
			      bl3 = (a & 0xffff) | (b << 16);

			      ah1 = bh0;
			      ah2 = bh1;
			      ah3 = bh2;
			      ah4 = bh3;
			      ah5 = bh4;
			      ah6 = bh5;
			      ah7 = bh6;
			      ah0 = bh7;

			      al1 = bl0;
			      al2 = bl1;
			      al3 = bl2;
			      al4 = bl3;
			      al5 = bl4;
			      al6 = bl5;
			      al7 = bl6;
			      al0 = bl7;

			      if (i%16 === 15) {
			        for (j = 0; j < 16; j++) {
			          // add
			          h = wh[j];
			          l = wl[j];

			          a = l & 0xffff; b = l >>> 16;
			          c = h & 0xffff; d = h >>> 16;

			          h = wh[(j+9)%16];
			          l = wl[(j+9)%16];

			          a += l & 0xffff; b += l >>> 16;
			          c += h & 0xffff; d += h >>> 16;

			          // sigma0
			          th = wh[(j+1)%16];
			          tl = wl[(j+1)%16];
			          h = ((th >>> 1) | (tl << (32-1))) ^ ((th >>> 8) | (tl << (32-8))) ^ (th >>> 7);
			          l = ((tl >>> 1) | (th << (32-1))) ^ ((tl >>> 8) | (th << (32-8))) ^ ((tl >>> 7) | (th << (32-7)));

			          a += l & 0xffff; b += l >>> 16;
			          c += h & 0xffff; d += h >>> 16;

			          // sigma1
			          th = wh[(j+14)%16];
			          tl = wl[(j+14)%16];
			          h = ((th >>> 19) | (tl << (32-19))) ^ ((tl >>> (61-32)) | (th << (32-(61-32)))) ^ (th >>> 6);
			          l = ((tl >>> 19) | (th << (32-19))) ^ ((th >>> (61-32)) | (tl << (32-(61-32)))) ^ ((tl >>> 6) | (th << (32-6)));

			          a += l & 0xffff; b += l >>> 16;
			          c += h & 0xffff; d += h >>> 16;

			          b += a >>> 16;
			          c += b >>> 16;
			          d += c >>> 16;

			          wh[j] = (c & 0xffff) | (d << 16);
			          wl[j] = (a & 0xffff) | (b << 16);
			        }
			      }
			    }

			    // add
			    h = ah0;
			    l = al0;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[0];
			    l = hl[0];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[0] = ah0 = (c & 0xffff) | (d << 16);
			    hl[0] = al0 = (a & 0xffff) | (b << 16);

			    h = ah1;
			    l = al1;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[1];
			    l = hl[1];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[1] = ah1 = (c & 0xffff) | (d << 16);
			    hl[1] = al1 = (a & 0xffff) | (b << 16);

			    h = ah2;
			    l = al2;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[2];
			    l = hl[2];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[2] = ah2 = (c & 0xffff) | (d << 16);
			    hl[2] = al2 = (a & 0xffff) | (b << 16);

			    h = ah3;
			    l = al3;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[3];
			    l = hl[3];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[3] = ah3 = (c & 0xffff) | (d << 16);
			    hl[3] = al3 = (a & 0xffff) | (b << 16);

			    h = ah4;
			    l = al4;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[4];
			    l = hl[4];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[4] = ah4 = (c & 0xffff) | (d << 16);
			    hl[4] = al4 = (a & 0xffff) | (b << 16);

			    h = ah5;
			    l = al5;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[5];
			    l = hl[5];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[5] = ah5 = (c & 0xffff) | (d << 16);
			    hl[5] = al5 = (a & 0xffff) | (b << 16);

			    h = ah6;
			    l = al6;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[6];
			    l = hl[6];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[6] = ah6 = (c & 0xffff) | (d << 16);
			    hl[6] = al6 = (a & 0xffff) | (b << 16);

			    h = ah7;
			    l = al7;

			    a = l & 0xffff; b = l >>> 16;
			    c = h & 0xffff; d = h >>> 16;

			    h = hh[7];
			    l = hl[7];

			    a += l & 0xffff; b += l >>> 16;
			    c += h & 0xffff; d += h >>> 16;

			    b += a >>> 16;
			    c += b >>> 16;
			    d += c >>> 16;

			    hh[7] = ah7 = (c & 0xffff) | (d << 16);
			    hl[7] = al7 = (a & 0xffff) | (b << 16);

			    pos += 128;
			    n -= 128;
			  }

			  return n;
			}

			function crypto_hash(out, m, n) {
			  var hh = new Int32Array(8),
			      hl = new Int32Array(8),
			      x = new Uint8Array(256),
			      i, b = n;

			  hh[0] = 0x6a09e667;
			  hh[1] = 0xbb67ae85;
			  hh[2] = 0x3c6ef372;
			  hh[3] = 0xa54ff53a;
			  hh[4] = 0x510e527f;
			  hh[5] = 0x9b05688c;
			  hh[6] = 0x1f83d9ab;
			  hh[7] = 0x5be0cd19;

			  hl[0] = 0xf3bcc908;
			  hl[1] = 0x84caa73b;
			  hl[2] = 0xfe94f82b;
			  hl[3] = 0x5f1d36f1;
			  hl[4] = 0xade682d1;
			  hl[5] = 0x2b3e6c1f;
			  hl[6] = 0xfb41bd6b;
			  hl[7] = 0x137e2179;

			  crypto_hashblocks_hl(hh, hl, m, n);
			  n %= 128;

			  for (i = 0; i < n; i++) x[i] = m[b-n+i];
			  x[n] = 128;

			  n = 256-128*(n<112?1:0);
			  x[n-9] = 0;
			  ts64(x, n-8,  (b / 0x20000000) | 0, b << 3);
			  crypto_hashblocks_hl(hh, hl, x, n);

			  for (i = 0; i < 8; i++) ts64(out, 8*i, hh[i], hl[i]);

			  return 0;
			}

			function add(p, q) {
			  var a = gf(), b = gf(), c = gf(),
			      d = gf(), e = gf(), f = gf(),
			      g = gf(), h = gf(), t = gf();

			  Z(a, p[1], p[0]);
			  Z(t, q[1], q[0]);
			  M(a, a, t);
			  A(b, p[0], p[1]);
			  A(t, q[0], q[1]);
			  M(b, b, t);
			  M(c, p[3], q[3]);
			  M(c, c, D2);
			  M(d, p[2], q[2]);
			  A(d, d, d);
			  Z(e, b, a);
			  Z(f, d, c);
			  A(g, d, c);
			  A(h, b, a);

			  M(p[0], e, f);
			  M(p[1], h, g);
			  M(p[2], g, f);
			  M(p[3], e, h);
			}

			function cswap(p, q, b) {
			  var i;
			  for (i = 0; i < 4; i++) {
			    sel25519(p[i], q[i], b);
			  }
			}

			function pack(r, p) {
			  var tx = gf(), ty = gf(), zi = gf();
			  inv25519(zi, p[2]);
			  M(tx, p[0], zi);
			  M(ty, p[1], zi);
			  pack25519(r, ty);
			  r[31] ^= par25519(tx) << 7;
			}

			function scalarmult(p, q, s) {
			  var b, i;
			  set25519(p[0], gf0);
			  set25519(p[1], gf1);
			  set25519(p[2], gf1);
			  set25519(p[3], gf0);
			  for (i = 255; i >= 0; --i) {
			    b = (s[(i/8)|0] >> (i&7)) & 1;
			    cswap(p, q, b);
			    add(q, p);
			    add(p, p);
			    cswap(p, q, b);
			  }
			}

			function scalarbase(p, s) {
			  var q = [gf(), gf(), gf(), gf()];
			  set25519(q[0], X);
			  set25519(q[1], Y);
			  set25519(q[2], gf1);
			  M(q[3], X, Y);
			  scalarmult(p, q, s);
			}

			function crypto_sign_keypair(pk, sk, seeded) {
			  var d = new Uint8Array(64);
			  var p = [gf(), gf(), gf(), gf()];
			  var i;

			  if (!seeded) randombytes(sk, 32);
			  crypto_hash(d, sk, 32);
			  d[0] &= 248;
			  d[31] &= 127;
			  d[31] |= 64;

			  scalarbase(p, d);
			  pack(pk, p);

			  for (i = 0; i < 32; i++) sk[i+32] = pk[i];
			  return 0;
			}

			var L = new Float64Array([0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x10]);

			function modL(r, x) {
			  var carry, i, j, k;
			  for (i = 63; i >= 32; --i) {
			    carry = 0;
			    for (j = i - 32, k = i - 12; j < k; ++j) {
			      x[j] += carry - 16 * x[i] * L[j - (i - 32)];
			      carry = Math.floor((x[j] + 128) / 256);
			      x[j] -= carry * 256;
			    }
			    x[j] += carry;
			    x[i] = 0;
			  }
			  carry = 0;
			  for (j = 0; j < 32; j++) {
			    x[j] += carry - (x[31] >> 4) * L[j];
			    carry = x[j] >> 8;
			    x[j] &= 255;
			  }
			  for (j = 0; j < 32; j++) x[j] -= carry * L[j];
			  for (i = 0; i < 32; i++) {
			    x[i+1] += x[i] >> 8;
			    r[i] = x[i] & 255;
			  }
			}

			function reduce(r) {
			  var x = new Float64Array(64), i;
			  for (i = 0; i < 64; i++) x[i] = r[i];
			  for (i = 0; i < 64; i++) r[i] = 0;
			  modL(r, x);
			}

			// Note: difference from C - smlen returned, not passed as argument.
			function crypto_sign(sm, m, n, sk) {
			  var d = new Uint8Array(64), h = new Uint8Array(64), r = new Uint8Array(64);
			  var i, j, x = new Float64Array(64);
			  var p = [gf(), gf(), gf(), gf()];

			  crypto_hash(d, sk, 32);
			  d[0] &= 248;
			  d[31] &= 127;
			  d[31] |= 64;

			  var smlen = n + 64;
			  for (i = 0; i < n; i++) sm[64 + i] = m[i];
			  for (i = 0; i < 32; i++) sm[32 + i] = d[32 + i];

			  crypto_hash(r, sm.subarray(32), n+32);
			  reduce(r);
			  scalarbase(p, r);
			  pack(sm, p);

			  for (i = 32; i < 64; i++) sm[i] = sk[i];
			  crypto_hash(h, sm, n + 64);
			  reduce(h);

			  for (i = 0; i < 64; i++) x[i] = 0;
			  for (i = 0; i < 32; i++) x[i] = r[i];
			  for (i = 0; i < 32; i++) {
			    for (j = 0; j < 32; j++) {
			      x[i+j] += h[i] * d[j];
			    }
			  }

			  modL(sm.subarray(32), x);
			  return smlen;
			}

			function unpackneg(r, p) {
			  var t = gf(), chk = gf(), num = gf(),
			      den = gf(), den2 = gf(), den4 = gf(),
			      den6 = gf();

			  set25519(r[2], gf1);
			  unpack25519(r[1], p);
			  S(num, r[1]);
			  M(den, num, D);
			  Z(num, num, r[2]);
			  A(den, r[2], den);

			  S(den2, den);
			  S(den4, den2);
			  M(den6, den4, den2);
			  M(t, den6, num);
			  M(t, t, den);

			  pow2523(t, t);
			  M(t, t, num);
			  M(t, t, den);
			  M(t, t, den);
			  M(r[0], t, den);

			  S(chk, r[0]);
			  M(chk, chk, den);
			  if (neq25519(chk, num)) M(r[0], r[0], I);

			  S(chk, r[0]);
			  M(chk, chk, den);
			  if (neq25519(chk, num)) return -1;

			  if (par25519(r[0]) === (p[31]>>7)) Z(r[0], gf0, r[0]);

			  M(r[3], r[0], r[1]);
			  return 0;
			}

			function crypto_sign_open(m, sm, n, pk) {
			  var i;
			  var t = new Uint8Array(32), h = new Uint8Array(64);
			  var p = [gf(), gf(), gf(), gf()],
			      q = [gf(), gf(), gf(), gf()];

			  if (n < 64) return -1;

			  if (unpackneg(q, pk)) return -1;

			  for (i = 0; i < n; i++) m[i] = sm[i];
			  for (i = 0; i < 32; i++) m[i+32] = pk[i];
			  crypto_hash(h, m, n);
			  reduce(h);
			  scalarmult(p, q, h);

			  scalarbase(q, sm.subarray(32));
			  add(p, q);
			  pack(t, p);

			  n -= 64;
			  if (crypto_verify_32(sm, 0, t, 0)) {
			    for (i = 0; i < n; i++) m[i] = 0;
			    return -1;
			  }

			  for (i = 0; i < n; i++) m[i] = sm[i + 64];
			  return n;
			}

			var crypto_secretbox_KEYBYTES = 32,
			    crypto_secretbox_NONCEBYTES = 24,
			    crypto_secretbox_ZEROBYTES = 32,
			    crypto_secretbox_BOXZEROBYTES = 16,
			    crypto_scalarmult_BYTES = 32,
			    crypto_scalarmult_SCALARBYTES = 32,
			    crypto_box_PUBLICKEYBYTES = 32,
			    crypto_box_SECRETKEYBYTES = 32,
			    crypto_box_BEFORENMBYTES = 32,
			    crypto_box_NONCEBYTES = crypto_secretbox_NONCEBYTES,
			    crypto_box_ZEROBYTES = crypto_secretbox_ZEROBYTES,
			    crypto_box_BOXZEROBYTES = crypto_secretbox_BOXZEROBYTES,
			    crypto_sign_BYTES = 64,
			    crypto_sign_PUBLICKEYBYTES = 32,
			    crypto_sign_SECRETKEYBYTES = 64,
			    crypto_sign_SEEDBYTES = 32,
			    crypto_hash_BYTES = 64;

			nacl.lowlevel = {
			  crypto_core_hsalsa20: crypto_core_hsalsa20,
			  crypto_stream_xor: crypto_stream_xor,
			  crypto_stream: crypto_stream,
			  crypto_stream_salsa20_xor: crypto_stream_salsa20_xor,
			  crypto_stream_salsa20: crypto_stream_salsa20,
			  crypto_onetimeauth: crypto_onetimeauth,
			  crypto_onetimeauth_verify: crypto_onetimeauth_verify,
			  crypto_verify_16: crypto_verify_16,
			  crypto_verify_32: crypto_verify_32,
			  crypto_secretbox: crypto_secretbox,
			  crypto_secretbox_open: crypto_secretbox_open,
			  crypto_scalarmult: crypto_scalarmult,
			  crypto_scalarmult_base: crypto_scalarmult_base,
			  crypto_box_beforenm: crypto_box_beforenm,
			  crypto_box_afternm: crypto_box_afternm,
			  crypto_box: crypto_box,
			  crypto_box_open: crypto_box_open,
			  crypto_box_keypair: crypto_box_keypair,
			  crypto_hash: crypto_hash,
			  crypto_sign: crypto_sign,
			  crypto_sign_keypair: crypto_sign_keypair,
			  crypto_sign_open: crypto_sign_open,

			  crypto_secretbox_KEYBYTES: crypto_secretbox_KEYBYTES,
			  crypto_secretbox_NONCEBYTES: crypto_secretbox_NONCEBYTES,
			  crypto_secretbox_ZEROBYTES: crypto_secretbox_ZEROBYTES,
			  crypto_secretbox_BOXZEROBYTES: crypto_secretbox_BOXZEROBYTES,
			  crypto_scalarmult_BYTES: crypto_scalarmult_BYTES,
			  crypto_scalarmult_SCALARBYTES: crypto_scalarmult_SCALARBYTES,
			  crypto_box_PUBLICKEYBYTES: crypto_box_PUBLICKEYBYTES,
			  crypto_box_SECRETKEYBYTES: crypto_box_SECRETKEYBYTES,
			  crypto_box_BEFORENMBYTES: crypto_box_BEFORENMBYTES,
			  crypto_box_NONCEBYTES: crypto_box_NONCEBYTES,
			  crypto_box_ZEROBYTES: crypto_box_ZEROBYTES,
			  crypto_box_BOXZEROBYTES: crypto_box_BOXZEROBYTES,
			  crypto_sign_BYTES: crypto_sign_BYTES,
			  crypto_sign_PUBLICKEYBYTES: crypto_sign_PUBLICKEYBYTES,
			  crypto_sign_SECRETKEYBYTES: crypto_sign_SECRETKEYBYTES,
			  crypto_sign_SEEDBYTES: crypto_sign_SEEDBYTES,
			  crypto_hash_BYTES: crypto_hash_BYTES,

			  gf: gf,
			  D: D,
			  L: L,
			  pack25519: pack25519,
			  unpack25519: unpack25519,
			  M: M,
			  A: A,
			  S: S,
			  Z: Z,
			  pow2523: pow2523,
			  add: add,
			  set25519: set25519,
			  modL: modL,
			  scalarmult: scalarmult,
			  scalarbase: scalarbase,
			};

			/* High-level API */

			function checkLengths(k, n) {
			  if (k.length !== crypto_secretbox_KEYBYTES) throw new Error('bad key size');
			  if (n.length !== crypto_secretbox_NONCEBYTES) throw new Error('bad nonce size');
			}

			function checkBoxLengths(pk, sk) {
			  if (pk.length !== crypto_box_PUBLICKEYBYTES) throw new Error('bad public key size');
			  if (sk.length !== crypto_box_SECRETKEYBYTES) throw new Error('bad secret key size');
			}

			function checkArrayTypes() {
			  for (var i = 0; i < arguments.length; i++) {
			    if (!(arguments[i] instanceof Uint8Array))
			      throw new TypeError('unexpected type, use Uint8Array');
			  }
			}

			function cleanup(arr) {
			  for (var i = 0; i < arr.length; i++) arr[i] = 0;
			}

			nacl.randomBytes = function(n) {
			  var b = new Uint8Array(n);
			  randombytes(b, n);
			  return b;
			};

			nacl.secretbox = function(msg, nonce, key) {
			  checkArrayTypes(msg, nonce, key);
			  checkLengths(key, nonce);
			  var m = new Uint8Array(crypto_secretbox_ZEROBYTES + msg.length);
			  var c = new Uint8Array(m.length);
			  for (var i = 0; i < msg.length; i++) m[i+crypto_secretbox_ZEROBYTES] = msg[i];
			  crypto_secretbox(c, m, m.length, nonce, key);
			  return c.subarray(crypto_secretbox_BOXZEROBYTES);
			};

			nacl.secretbox.open = function(box, nonce, key) {
			  checkArrayTypes(box, nonce, key);
			  checkLengths(key, nonce);
			  var c = new Uint8Array(crypto_secretbox_BOXZEROBYTES + box.length);
			  var m = new Uint8Array(c.length);
			  for (var i = 0; i < box.length; i++) c[i+crypto_secretbox_BOXZEROBYTES] = box[i];
			  if (c.length < 32) return null;
			  if (crypto_secretbox_open(m, c, c.length, nonce, key) !== 0) return null;
			  return m.subarray(crypto_secretbox_ZEROBYTES);
			};

			nacl.secretbox.keyLength = crypto_secretbox_KEYBYTES;
			nacl.secretbox.nonceLength = crypto_secretbox_NONCEBYTES;
			nacl.secretbox.overheadLength = crypto_secretbox_BOXZEROBYTES;

			nacl.scalarMult = function(n, p) {
			  checkArrayTypes(n, p);
			  if (n.length !== crypto_scalarmult_SCALARBYTES) throw new Error('bad n size');
			  if (p.length !== crypto_scalarmult_BYTES) throw new Error('bad p size');
			  var q = new Uint8Array(crypto_scalarmult_BYTES);
			  crypto_scalarmult(q, n, p);
			  return q;
			};

			nacl.scalarMult.base = function(n) {
			  checkArrayTypes(n);
			  if (n.length !== crypto_scalarmult_SCALARBYTES) throw new Error('bad n size');
			  var q = new Uint8Array(crypto_scalarmult_BYTES);
			  crypto_scalarmult_base(q, n);
			  return q;
			};

			nacl.scalarMult.scalarLength = crypto_scalarmult_SCALARBYTES;
			nacl.scalarMult.groupElementLength = crypto_scalarmult_BYTES;

			nacl.box = function(msg, nonce, publicKey, secretKey) {
			  var k = nacl.box.before(publicKey, secretKey);
			  return nacl.secretbox(msg, nonce, k);
			};

			nacl.box.before = function(publicKey, secretKey) {
			  checkArrayTypes(publicKey, secretKey);
			  checkBoxLengths(publicKey, secretKey);
			  var k = new Uint8Array(crypto_box_BEFORENMBYTES);
			  crypto_box_beforenm(k, publicKey, secretKey);
			  return k;
			};

			nacl.box.after = nacl.secretbox;

			nacl.box.open = function(msg, nonce, publicKey, secretKey) {
			  var k = nacl.box.before(publicKey, secretKey);
			  return nacl.secretbox.open(msg, nonce, k);
			};

			nacl.box.open.after = nacl.secretbox.open;

			nacl.box.keyPair = function() {
			  var pk = new Uint8Array(crypto_box_PUBLICKEYBYTES);
			  var sk = new Uint8Array(crypto_box_SECRETKEYBYTES);
			  crypto_box_keypair(pk, sk);
			  return {publicKey: pk, secretKey: sk};
			};

			nacl.box.keyPair.fromSecretKey = function(secretKey) {
			  checkArrayTypes(secretKey);
			  if (secretKey.length !== crypto_box_SECRETKEYBYTES)
			    throw new Error('bad secret key size');
			  var pk = new Uint8Array(crypto_box_PUBLICKEYBYTES);
			  crypto_scalarmult_base(pk, secretKey);
			  return {publicKey: pk, secretKey: new Uint8Array(secretKey)};
			};

			nacl.box.publicKeyLength = crypto_box_PUBLICKEYBYTES;
			nacl.box.secretKeyLength = crypto_box_SECRETKEYBYTES;
			nacl.box.sharedKeyLength = crypto_box_BEFORENMBYTES;
			nacl.box.nonceLength = crypto_box_NONCEBYTES;
			nacl.box.overheadLength = nacl.secretbox.overheadLength;

			nacl.sign = function(msg, secretKey) {
			  checkArrayTypes(msg, secretKey);
			  if (secretKey.length !== crypto_sign_SECRETKEYBYTES)
			    throw new Error('bad secret key size');
			  var signedMsg = new Uint8Array(crypto_sign_BYTES+msg.length);
			  crypto_sign(signedMsg, msg, msg.length, secretKey);
			  return signedMsg;
			};

			nacl.sign.open = function(signedMsg, publicKey) {
			  checkArrayTypes(signedMsg, publicKey);
			  if (publicKey.length !== crypto_sign_PUBLICKEYBYTES)
			    throw new Error('bad public key size');
			  var tmp = new Uint8Array(signedMsg.length);
			  var mlen = crypto_sign_open(tmp, signedMsg, signedMsg.length, publicKey);
			  if (mlen < 0) return null;
			  var m = new Uint8Array(mlen);
			  for (var i = 0; i < m.length; i++) m[i] = tmp[i];
			  return m;
			};

			nacl.sign.detached = function(msg, secretKey) {
			  var signedMsg = nacl.sign(msg, secretKey);
			  var sig = new Uint8Array(crypto_sign_BYTES);
			  for (var i = 0; i < sig.length; i++) sig[i] = signedMsg[i];
			  return sig;
			};

			nacl.sign.detached.verify = function(msg, sig, publicKey) {
			  checkArrayTypes(msg, sig, publicKey);
			  if (sig.length !== crypto_sign_BYTES)
			    throw new Error('bad signature size');
			  if (publicKey.length !== crypto_sign_PUBLICKEYBYTES)
			    throw new Error('bad public key size');
			  var sm = new Uint8Array(crypto_sign_BYTES + msg.length);
			  var m = new Uint8Array(crypto_sign_BYTES + msg.length);
			  var i;
			  for (i = 0; i < crypto_sign_BYTES; i++) sm[i] = sig[i];
			  for (i = 0; i < msg.length; i++) sm[i+crypto_sign_BYTES] = msg[i];
			  return (crypto_sign_open(m, sm, sm.length, publicKey) >= 0);
			};

			nacl.sign.keyPair = function() {
			  var pk = new Uint8Array(crypto_sign_PUBLICKEYBYTES);
			  var sk = new Uint8Array(crypto_sign_SECRETKEYBYTES);
			  crypto_sign_keypair(pk, sk);
			  return {publicKey: pk, secretKey: sk};
			};

			nacl.sign.keyPair.fromSecretKey = function(secretKey) {
			  checkArrayTypes(secretKey);
			  if (secretKey.length !== crypto_sign_SECRETKEYBYTES)
			    throw new Error('bad secret key size');
			  var pk = new Uint8Array(crypto_sign_PUBLICKEYBYTES);
			  for (var i = 0; i < pk.length; i++) pk[i] = secretKey[32+i];
			  return {publicKey: pk, secretKey: new Uint8Array(secretKey)};
			};

			nacl.sign.keyPair.fromSeed = function(seed) {
			  checkArrayTypes(seed);
			  if (seed.length !== crypto_sign_SEEDBYTES)
			    throw new Error('bad seed size');
			  var pk = new Uint8Array(crypto_sign_PUBLICKEYBYTES);
			  var sk = new Uint8Array(crypto_sign_SECRETKEYBYTES);
			  for (var i = 0; i < 32; i++) sk[i] = seed[i];
			  crypto_sign_keypair(pk, sk, true);
			  return {publicKey: pk, secretKey: sk};
			};

			nacl.sign.publicKeyLength = crypto_sign_PUBLICKEYBYTES;
			nacl.sign.secretKeyLength = crypto_sign_SECRETKEYBYTES;
			nacl.sign.seedLength = crypto_sign_SEEDBYTES;
			nacl.sign.signatureLength = crypto_sign_BYTES;

			nacl.hash = function(msg) {
			  checkArrayTypes(msg);
			  var h = new Uint8Array(crypto_hash_BYTES);
			  crypto_hash(h, msg, msg.length);
			  return h;
			};

			nacl.hash.hashLength = crypto_hash_BYTES;

			nacl.verify = function(x, y) {
			  checkArrayTypes(x, y);
			  // Zero length arguments are considered not equal.
			  if (x.length === 0 || y.length === 0) return false;
			  if (x.length !== y.length) return false;
			  return (vn(x, 0, y, 0, x.length) === 0) ? true : false;
			};

			nacl.setPRNG = function(fn) {
			  randombytes = fn;
			};

			(function() {
			  // Initialize PRNG if environment provides CSPRNG.
			  // If not, methods calling randombytes will throw.
			  var crypto = typeof self !== 'undefined' ? (self.crypto || self.msCrypto) : null;
			  if (crypto && crypto.getRandomValues) {
			    // Browsers.
			    var QUOTA = 65536;
			    nacl.setPRNG(function(x, n) {
			      var i, v = new Uint8Array(n);
			      for (i = 0; i < n; i += QUOTA) {
			        crypto.getRandomValues(v.subarray(i, i + Math.min(n - i, QUOTA)));
			      }
			      for (i = 0; i < n; i++) x[i] = v[i];
			      cleanup(v);
			    });
			  } else if (typeof commonjsRequire !== 'undefined') {
			    // Node.js.
			    // crypto = require('crypto');
			    if (crypto && crypto.randomBytes) {
			      nacl.setPRNG(function(x, n) {
			        var i, v = crypto.randomBytes(n);
			        for (i = 0; i < n; i++) x[i] = v[i];
			        cleanup(v);
			      });
			    }
			  }
			})();

			})(module.exports ? module.exports : (self.nacl = self.nacl || {}));
		} (naclFast));
		return naclFast.exports;
	}

	var naclUtil$1 = {exports: {}};

	var naclUtil = naclUtil$1.exports;

	var hasRequiredNaclUtil;

	function requireNaclUtil () {
		if (hasRequiredNaclUtil) return naclUtil$1.exports;
		hasRequiredNaclUtil = 1;
		(function (module) {
			// Written in 2014-2016 by Dmitry Chestnykh and Devi Mandiri.
			// Public domain.
			(function(root, f) {
			  if (module.exports) module.exports = f();
			  else if (root.nacl) root.nacl.util = f();
			  else {
			    root.nacl = {};
			    root.nacl.util = f();
			  }
			}(naclUtil, function() {

			  var util = {};

			  function validateBase64(s) {
			    if (!(/^(?:[A-Za-z0-9+\/]{2}[A-Za-z0-9+\/]{2})*(?:[A-Za-z0-9+\/]{2}==|[A-Za-z0-9+\/]{3}=)?$/.test(s))) {
			      throw new TypeError('invalid encoding');
			    }
			  }

			  util.decodeUTF8 = function(s) {
			    if (typeof s !== 'string') throw new TypeError('expected string');
			    var i, d = unescape(encodeURIComponent(s)), b = new Uint8Array(d.length);
			    for (i = 0; i < d.length; i++) b[i] = d.charCodeAt(i);
			    return b;
			  };

			  util.encodeUTF8 = function(arr) {
			    var i, s = [];
			    for (i = 0; i < arr.length; i++) s.push(String.fromCharCode(arr[i]));
			    return decodeURIComponent(escape(s.join('')));
			  };

			  if (typeof atob === 'undefined') {
			    // Node.js

			    if (typeof Buffer.from !== 'undefined') {
			       // Node v6 and later
			      util.encodeBase64 = function (arr) { // v6 and later
			          return Buffer.from(arr).toString('base64');
			      };

			      util.decodeBase64 = function (s) {
			        validateBase64(s);
			        return new Uint8Array(Array.prototype.slice.call(Buffer.from(s, 'base64'), 0));
			      };

			    } else {
			      // Node earlier than v6
			      util.encodeBase64 = function (arr) { // v6 and later
			        return (new Buffer(arr)).toString('base64');
			      };

			      util.decodeBase64 = function(s) {
			        validateBase64(s);
			        return new Uint8Array(Array.prototype.slice.call(new Buffer(s, 'base64'), 0));
			      };
			    }

			  } else {
			    // Browsers

			    util.encodeBase64 = function(arr) {
			      var i, s = [], len = arr.length;
			      for (i = 0; i < len; i++) s.push(String.fromCharCode(arr[i]));
			      return btoa(s.join(''));
			    };

			    util.decodeBase64 = function(s) {
			      validateBase64(s);
			      var i, d = atob(s), b = new Uint8Array(d.length);
			      for (i = 0; i < d.length; i++) b[i] = d.charCodeAt(i);
			      return b;
			    };

			  }

			  return util;

			}));
		} (naclUtil$1));
		return naclUtil$1.exports;
	}

	/*
	 * Copyright 2024 XWiki SAS
	 *
	 * This is free software; you can redistribute it and/or modify it
	 * under the terms of the GNU Lesser General Public License as
	 * published by the Free Software Foundation; either version 2.1 of
	 * the License, or (at your option) any later version.
	 *
	 * This software is distributed in the hope that it will be useful,
	 * but WITHOUT ANY WARRANTY; without even the implied warranty of
	 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
	 * Lesser General Public License for more details.
	 *
	 * You should have received a copy of the GNU Lesser General Public
	 * License along with this software; if not, write to the Free
	 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
	 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
	 */

	var hasRequiredChainpadNetflux;

	function requireChainpadNetflux () {
		if (hasRequiredChainpadNetflux) return chainpadNetflux.exports;
		hasRequiredChainpadNetflux = 1;
		(function (module) {
			(function () {
			var factory = function (Netflux, Nacl, NaclUtil) {
			    var USE_HISTORY = true;
			    var CPNF = {};

			    var verbose = function (x) { console.log(x); };
			    verbose = function () {}; // comment out to enable verbose logging

			    var unBencode = function (str) { return str.replace(/^\d+:/, ''); };

			    var removeCp = CPNF.removeCp = function (str) {
			        return str.replace(/^cp\|([A-Za-z0-9+\/=]{0,20}\|)?/, '');
			    };

			    CPNF.start = function (config) {
			        // make sure configuration is defined
			        config = config || {};

			        var network = config.network;
			        var websocketUrl = config.websocketURL;
			        var userName = config.userName;
			        var channel = config.channel;
			        var Crypto = config.crypto;
			        var readOnly = config.readOnly || false;
			        var ChainPad = !config.noChainPad && (config.ChainPad || globalThis.ChainPad);
			        var useHistory = (typeof(config.useHistory) === 'undefined') ? USE_HISTORY : !!config.useHistory;
			        var stopped = false;
			        var lastKnownHash = config.lastKnownHash;
			        var lastSent = {};
			        var messagesQueue = [];

			        var priority = config.priority || 2;

			        var Cache = config.Cache;
			        var channelCache;
			        var initialCache = false;

			        var txid = Math.floor(Math.random() * 1000000);

			        var metadata = config.metadata || {};
			        var validateKey = metadata.validateKey = config.validateKey || metadata.validateKey;
			        metadata.owners = config.owners || metadata.owners;
			        metadata.expire = config.expire || metadata.expire;

			        var initializing = true;
			        var reconnecting = false;
			        var toReturn = {
			            setReadOnly: function (state, crypto) {
			                readOnly = state;
			                if (crypto) {
			                    Crypto = crypto;
			                }
			            }
			        };
			        var joinSession = function () {};
			        var realtime;
			        var lastKnownHistoryKeeper;
			        var historyKeeperChange = [];
			        var wcObject = {
			            send: function () {}
			        };

			        var createRealtime = function() {
			            if (realtime && typeof(realtime.abort) === "function") { realtime.abort(); }
			            var chainpad = ChainPad.create({
			                userName: userName,
			                initialState: config.initialState,
			                transformFunction: config.transformFunction,
			                patchTransformer: config.patchTransformer,
			                validateContent: config.validateContent,
			                avgSyncMilliseconds: config.avgSyncMilliseconds,
			                logLevel: typeof(config.logLevel) !== 'undefined'? config.logLevel : 1
			            });

			            // If we have a cache, use it: if this cache is deprecated, ChainPad's pruning system
			            // will automatically delete it from memory
			            if (Cache && Array.isArray(channelCache) && channelCache.length) {
			                channelCache.forEach(function (obj) {
			                    var patch = obj.patch;
			                    if (!/^\[/.test(patch)) {
			                        try {
			                            patch = Crypto.decrypt(patch, validateKey, true);
			                        } catch (err) {
			                            console.error(patch, validateKey, channel);
			                            console.error(err);
			                        }
			                        patch = unBencode(patch);
			                    }
			                    chainpad.message(patch);
			                });
			                // If userDoc is empty string, delete the cache
			                var doc = chainpad.getUserDoc();
			                if (doc === '') {
			                    chainpad.abort();
			                    channelCache = [];
			                    Cache.clearChannel(channel);
			                    return createRealtime();
			                }
			            }

			            // Sending a message...
			            chainpad.onMessage(function (msg, cb, curve) {
			                wcObject.send(msg, cb, curve);
			            });

			            chainpad.onPatch(function (patch) {
			                if (config.onRemote) {
			                    config.onRemote({
			                        realtime: chainpad,
			                        patch
			                    });
			                }
			            });

			            return chainpad;
			        };

			        var userList = {
			            change : [],
			            onChange : function(newData) {
			                userList.change.forEach(function (el) {
			                    el(newData);
			                });
			            },
			            users: []
			        };

			        var onJoining = function(peer) {
			            if (config.onJoin)  { config.onJoin(peer); }
			            if(peer.length < 32) { return; }
			            var list = userList.users;
			            var index = list.indexOf(peer);
			            if(index === -1) {
			                userList.users.push(peer);
			            }
			            userList.onChange();
			        };

			        var connectTo = function () {};

			        // update UI components to show that one of the other peers has left
			        var onLeaving = function(peer) {
			            if (config.onLeave)  { config.onLeave(peer); }
			            var list = userList.users;
			            var index = list.indexOf(peer);
			            if(index !== -1) {
			                userList.users.splice(index, 1);
			            }
			            userList.onChange();
			        };

			        var onReady = function(wc, network) {
			            // Trigger onReady only if not ready yet. This is important because the history keeper sends a direct
			            // message through "network" when it is synced, and it triggers onReady for each channel joined.
			            if (!initializing) { return; }

			            // If we have a chainpad instance AND this instance is empty AND we have a
			            // non-empty cache, it means the cache is probably corrupted: reset with no cache.
			            // If we don't have a chainpad instance, the application has to detect itself if the
			            // cache is corrupted.
			            try {
			                var doc = realtime && realtime.getUserDoc();
			                if (initialCache && realtime && (doc === '' || doc === config.initialState)) {
			                    return void toReturn.resetCache();
			                }
			            } catch (e) {
			                console.error(e);
			            }

			            if (realtime) { realtime.start(); }

			            if(config.setMyID) {
			                config.setMyID({
			                    myID: wc.myID
			                });
			            }

			            // we're fully synced
			            initializing = false;

			            if (config.onReady) {
			                config.onReady({
			                    realtime: realtime,
			                    network: network,
			                    userList: userList,
			                    myId: wc.myID,
			                    leave: wc.leave,
			                    metadata: metadata,
			                });
			            }

			            if (messagesQueue.length) {
			                messagesQueue.forEach(function (f) {
			                    if (typeof(f) !== "function") { return; }
			                    f();
			                });
			                messagesQueue = [];
			            }
			        };

			        var onChannelError = function (parsed, wc) {
			            if (config.onChannelError) {
			                config.onChannelError({
			                    channel: wc.id,
			                    type: parsed.error,
			                    loaded: !initializing,
			                    error: parsed.error,
			                    message: parsed.message,
			                });
			            }
			            if (parsed.error === "EUNKNOWN") { // Invalid last known hash
			                lastKnownHash = undefined;
			                if (wc) { wc.leave(); }
			                // We're going to rejoin the channel without lastKnownHash.
			                // Kill chainpad and make a new one to start fresh.
			                if (Cache) {
			                    channelCache = [];
			                    Cache.clearChannel(channel, function () {
			                        if (ChainPad) {
			                            toReturn.realtime = realtime = createRealtime();
			                        }
			                        joinSession(network, connectTo);
			                    });
			                    return;
			                }
			                joinSession(network, connectTo);
			                return;
			            }
			            if (typeof (toReturn.stop) === "function") {
			                try {
			                    toReturn.stop();
			                } catch (e) {}
			            }
			        };

			        var firstFillCache = true;
			        var fillCache = function (obj) {
			            if (!Cache) { return; }
			            if (channelCache.length &&
			                channelCache[channelCache.length - 1].hash === obj.hash) { return; }

			            // Mark the first message of the cache as a checkpoint: it's either a true
			            // checkpoint and already marked as such, or it's the first message of the chain.
			            if (!channelCache.length && firstFillCache) {
			                obj.isCheckpoint = true;
			                firstFillCache = false;
			            }

			            // the cache should start with a "checkpoint"
			            if (!channelCache.length && !obj.isCheckpoint) { return; }
			            channelCache.push(obj);

			            Cache.storeCache(channel, validateKey, channelCache, function (err) {
			                if (err) {
			                    // One patch was not stored? invalidate the cache
			                    Cache.clearChannel(channel, function () {
			                        console.warn('Cache cleared', channel);
			                    });
			                    var _cache = channelCache;
			                    channelCache = [];
			                    return void console.error(err, channel, _cache, validateKey);
			                }
			            });
			        };

			        var onMessage = function (peer, msg, wc, network, direct) {
			            // unpack the history keeper from the webchannel
			            var hk = network.historyKeeper;
			            var isHk = peer === hk;

			            // Old server
			            if (wc && (msg === 0 || msg === '0')) {
			                return void onReady(wc, network);
			            }
			            if (direct && peer !== hk) {
			                return;
			            }
			            if (direct) {
			                var parsed = JSON.parse(msg);

			                // If there is a txid, make sure it's ours or abort
			                if (parsed.txid && parsed.txid !== txid) { return; }

			                if (parsed.validateKey && parsed.channel) {
			                    if (parsed.channel === wc.id && !validateKey) {
			                        validateKey = parsed.validateKey;
			                    }
			                    if (parsed.channel === wc.id) {
			                        metadata = parsed;
			                        if (config.onMetadataUpdate && !initializing) {
			                            config.onMetadataUpdate(metadata);
			                        }
			                    }
			                    // We have to return even if it is not the current channel:
			                    // we don't want to continue with other channels messages here
			                    return;
			                }
			                if (parsed.state && parsed.state === 1 && parsed.channel) {
			                    if (parsed.channel === wc.id) {
			                        // If some messages were sent locally but not received by the server,
			                        // callback with an error
			                        Object.keys(lastSent).forEach(function (h) {
			                            if (typeof(lastSent[h]) === "function") {
			                                lastSent[h]('FAILED');
			                            }
			                        });
			                        lastSent = {};
			                        onReady(wc, network);
			                    }
			                    // We have to return even if it is not the current channel:
			                    // we don't want to continue with other channels messages here
			                    return;
			                }
			            }
			            if (isHk) {
			                // if the peer is the 'history keeper', extract their message
			                var parsed1 = JSON.parse(msg);

			                // If there is a txid, make sure it's ours or abort
			                if (Array.isArray(parsed1) && parsed1[0] && parsed1[0] !== txid) {
			                    return;
			                }

			                // First check if it is an error message (EXPIRED/DELETED)
			                if (parsed1.channel === wc.id && parsed1.error) {
			                    onChannelError(parsed1, wc);
			                    return;
			                }

			                msg = parsed1[4];
			                // Check that this is a message for us
			                if (parsed1[3] !== wc.id) { return; }
			            }

			            lastKnownHash = msg.slice(0,64);

			            if (typeof(lastSent[lastKnownHash]) === "function") {
			                lastSent[lastKnownHash](null, lastKnownHash);
			                delete lastSent[lastKnownHash];
			                return;
			            }


			            var isCp = /^cp\|/.test(msg);
			            msg = removeCp(msg);
			            try {
			                msg = Crypto.decrypt(msg, validateKey, isHk);
			            } catch (err) {
			                console.error(msg, validateKey, channel);
			                console.error(err);
			            }

			            var senderCurve;
			            var isString = typeof(msg) === "string";
			            if (!isString && msg.content) {
			                senderCurve = msg.author;
			                msg = msg.content;
			            }

			            verbose(msg);

			            if (!initializing) {
			                if (config.onLocal) {
			                    config.onLocal(true);
			                }
			            }

			            // slice off the bencoded header
			            // Why are we getting bencoded stuff to begin with?
			            // FIXME this shouldn't be necessary
			            var message = isString ? unBencode(msg) : msg;

			            var apply = function () {
			                // pass the message into Chainpad
			                // don't block chainpad netflux if one handler throws
			                try {
			                    if (realtime && isString) { realtime.message(message); }
			                    if (config.onMessage) {
			                        var obj = {
			                            time: parsed1 ? parsed1[5] : (+new Date())
			                        };
			                        config.onMessage(message, peer, validateKey,
			                                         isCp, lastKnownHash, senderCurve, obj);
			                    }
			                    var isCacheCp = isCp;
			                    if (config.isCacheCheckpoint) {
			                        isCacheCp = config.isCacheCheckpoint(message, senderCurve);
			                    }
			                    fillCache({
			                        patch: message,
			                        hash: lastKnownHash,
			                        isCheckpoint: isCacheCp,
			                        author: senderCurve,
			                        time: parsed1 ? parsed1[5] : (+new Date())
			                    });
			                } catch (e) {
			                    console.error(e);
			                }
			            };

			            // If this is a message broadcasted to this channel by another user AND
			            // if we're not fully synced yet, put the message in a queue
			            if (initializing && peer !== hk) {
			                messagesQueue.push(apply);
			                return;
			            }

			            // Otherwise apply it directly
			            apply();
			        };

			        // If our provided crypto uses asymmetric encryption, we need to pass
			        // the recipient's curvePublic key
			        var msgOut = function(msg, curvePublic) {
			            if (readOnly) { return; }
			            try {
			                var cmsg = Crypto.encrypt(msg, curvePublic);
			                if (msg.indexOf('[4') === 0) {
			                    var id = '';
			                    if (Nacl && NaclUtil) {
			                        var hash = Nacl.hash(NaclUtil.decodeUTF8(msg));
			                        id = NaclUtil.encodeBase64(hash.slice(0, 8)) + '|';
			                    } else {
			                        console.log("Checkpoint sent without an ID. Nacl is missing.");
			                    }
			                    cmsg = 'cp|' + id + cmsg;
			                }
			                return cmsg;
			            } catch (err) {
			                console.log(msg);
			                throw err;
			            }
			        };

			        // We use an object to store the webchannel so that we don't have to push new handlers to chainpad
			        // and remove the old ones when reconnecting and keeping the same 'realtime' object
			        // See realtime.onMessage below: we call wc.bcast(...) but wc may change
			        var onOpen = function(wc, network, firstConnection) {
			            wcObject.wc = wc;
			            channel = wc.id;

			            // Add the existing peers in the userList
			            wc.members.forEach(onJoining);

			            // Add the handlers to the WebChannel
			            var onMessageHandler = function (msg, sender) { //Channel msg
			                onMessage(sender, msg, wc, network);
			            };
			            wc.on('message', onMessageHandler);
			            wc.on('join', onJoining);
			            wc.on('leave', onLeaving);

			            wcObject.stop = function () {
			                wc.off('message', onMessageHandler);
			                wc.off('join', onJoining);
			                wc.off('leave', onLeaving);
			                wc.leave();
			                if (realtime) {
			                    realtime.abort();
			                }
			            };

			            if (firstConnection) {
			                wcObject.send = function (_message, cb, curvePublic) {
			                    // Filter messages sent by Chainpad to make it compatible with Netflux
			                    var message = msgOut(_message, curvePublic);
			                    if(message) {
			                        var hash = message.slice(0, 64);
			                        var isCacheCp = /^cp\|/.test(message);
			                        if (config.isCacheCheckpoint) {
			                            isCacheCp = config.isCacheCheckpoint(_message, curvePublic);
			                        }

			                        // If we disconnect before receiving the ACK from the server, store cb
			                        // in memory to call it when we reconnect if we see our message in the
			                        // recent history. We also have to update the cache if the message
			                        // was successfully stored.
			                        lastSent[hash] = function (err, _hash) {
			                            if (!err && _hash) {
			                                fillCache({
			                                    patch: removeCp(_message),
			                                    hash: hash,
			                                    isCheckpoint: isCacheCp,
			                                    author: curvePublic,
			                                    time: +new Date()
			                                });
			                            }
			                            cb(err, _hash);
			                        };

			                        wcObject.wc.bcast(message).then(function() {
			                            lastKnownHash = hash;
			                            delete lastSent[hash];
			                            fillCache({
			                                patch: removeCp(_message),
			                                hash: hash,
			                                isCheckpoint: isCacheCp,
			                                author: curvePublic,
			                                time: +new Date()
			                            });
			                            cb(null, hash);
			                        }, function(err) {
			                            // The message has not been sent, display the error.
			                            console.error(err);

			                            if (err && (err.type === 'enoent' || err.type === 'ENOENT')) {
			                                // Channel not in memory on the server: join again
			                                wcObject.wc.leave();
			                                if (stopped) {
			                                    delete lastSent[hash];
			                                    return void cb('STOPPED');
			                                }
			                                initializing = true;
			                                network.join(channel, priority).then(function (wc) {
			                                    onOpen(wc, network, false);
			                                    wcObject.send(_message, cb, curvePublic);
			                                });
			                            } else {
			                                // Otherwise tell cryptpad that your message was not sent
			                                delete lastSent[hash];
			                                cb((err && err.type) || err);
			                            }
			                        });
			                    }
			                };

			                if (ChainPad && !realtime) {
			                    toReturn.realtime = realtime = createRealtime();
			                }

			                if (config.onInit) {
			                    config.onInit({
			                        myID: wc.myID,
			                        realtime: realtime,
			                        getLag: network.getLag,
			                        userList: userList,
			                        network: network,
			                        channel: channel,
			                    });
			                }

			            }

			            if (config.onConnect) {
			                config.onConnect(wc, wcObject.send);
			            }

			            // Get the channel history
			            if (useHistory) {
			                var hk;

			                wc.members.forEach(function (p) {
			                    if (p.length === 16) { hk = p; }
			                });
			                if (lastKnownHistoryKeeper !== hk) {
			                    network.historyKeeper = hk;
			                    lastKnownHistoryKeeper = hk;
			                    historyKeeperChange.forEach(function (f) {
			                        f(hk);
			                    });
			                }

			                // Add the validateKey if we are the channel creator and we have a validateKey
			                var sendGetHistory = function () {
			                    var cfg = {
			                        txid: txid,
			                        priority: priority,
			                        lastKnownHash: lastKnownHash,
			                        metadata: metadata
			                    };
			                    if (Cache && Array.isArray(channelCache) && channelCache.length) {
			                        cfg.lastKnownHash = channelCache[channelCache.length - 1].hash;
			                    }
			                    // Reset the queue when asking for history: the pending messages will be included
			                    // in the new history
			                    messagesQueue = [];
			                    var msg = ['GET_HISTORY', wc.id, cfg];
			                    if (hk) { network.sendto(hk, JSON.stringify(msg)); }
			                };
			                sendGetHistory();

			                // If the resulting chainpad is empty with our cache, reste it and ask for normal
			                // history.
			                toReturn.resetCache = function () {
			                    // ignore all history messages coming from the GET_HISTORY based on the cache:
			                    // use a new txid to ignore incoming messages
			                    initializing = true;
			                    channelCache = [];
			                    if (Cache) { Cache.clearChannel(channel); }
			                    txid = Math.floor(Math.random() * 1000000);
			                    onChannelError({
			                        error: "EUNKNOWN",
			                        message: "Corrupted cache"
			                    }, wc);
			                };
			            } else {
			                onReady(wc, network);
			            }
			        };

			        // Set a flag to avoid calling onAbort or onConnectionChange when the user is leaving the page
			        var isIntentionallyLeaving = false;
			        if (typeof(window) !== 'undefined') {
			            window.addEventListener("beforeunload", function () {
			                isIntentionallyLeaving = true;
			            });
			        }

			        var findChannelById = function(webChannels, channelId) {
			            var webChannel;

			            // Array.some terminates once a truthy value is returned
			            // best case is faster than forEach, though webchannel arrays seem
			            // to consistently have a length of 1
			            webChannels.some(function(chan) {
			                if(chan.id === channelId) { webChannel = chan; return true;}
			            });
			            return webChannel;
			        };

			        var onConnectError = function (err) {
			            if (config.onError) {
			                config.onError({
			                    type: err.type || err,
			                    message: err.message,
			                    error: err.type,
			                    loaded: !initializing
			                });
			            }
			        };

			        joinSession = function (endPoint, cb) {
			            var promise;
			            if (typeof(endPoint) === 'string') {
			                promise = Netflux.connect(endPoint);
			            }
			            var join = function () {
			                reconnecting = false;
			                // a websocket URL has been provided
			                // connect to it with Netflux.
			                if (typeof(endPoint) === 'string') {
			                    promise.then(cb, onConnectError);
			                } else if (typeof(endPoint.then) === 'function') {
			                    // a netflux network promise was provided
			                    // connect to it and use a channel
			                    endPoint.then(cb, onConnectError);
			                } else {
			                    // assume it's a network and try to connect.
			                    cb(endPoint);
			                }
			            };

			            // Check if we have a cache for this channel
			            if (Cache && !reconnecting) {
			                Cache.getChannelCache(channel, function (err, cache) {
			                    validateKey = cache ? cache.k : undefined;
			                    channelCache = cache ? cache.c : [];

			                    // Empty cache? join the network
			                    if (!channelCache.length) {
			                        return void join();
			                    }

			                    initialCache = true;

			                    // Existing cache: send the cache content and then join the network
			                    if (config.onCacheStart) {
			                        config.onCacheStart();
			                    }
			                    if (ChainPad) {
			                        toReturn.realtime = realtime = createRealtime();
			                    }

			                    // "createRealtime" will empty the cache if it detects that it results in an
			                    // empty string in chainpad
			                    if (!channelCache.length) { return void join(); }

			                    if (config.onMessage) {
			                        channelCache.forEach(function (obj) {
			                            var _obj = {
			                                time: obj.time
			                            };
			                            config.onMessage(obj.patch, "cache", validateKey,
			                                             obj.isCheckpoint, obj.hash, obj.author, _obj);
			                        });
			                    }
			                    if (config.onCacheReady) {
			                        config.onCacheReady({
			                            id: channel,
			                            realtime: realtime,
			                            networkPromise: promise
			                        });
			                    }

			                    join();
			                });
			                toReturn.resetCache = function () {
			                    if (Cache) { Cache.clearChannel(channel); }
			                    channelCache = [];
			                };
			                return;
			            }

			            // No cache provided, join the channel
			            join();
			        };

			        var firstConnection = true;
			        /*  Connect to the Netflux network, or fall back to a WebSocket
			            in theory this lets us connect to more netflux channels using only
			            one network. */
			        connectTo = function (network, first) {
			            if (stopped) { return; }
			            // join the netflux network, promise to handle opening of the channel
			            network.join(channel || null, priority).then(function(wc) {
			                if (stopped) {
			                    try { wc.leave(); } catch (e) {}
			                    return;
			                }
			                onOpen(wc, network, first);
			            }, function(error) {
			                // If there is an allow list and you're not authenticated yet,
			                // tyr to authenticate from CryptPad
			                if (error && error.type === 'ERESTRICTED' && Array.isArray(error.message)) {
			                    if (config.onRejected) {
			                        return void config.onRejected(error.message, function (err) {
			                            if (err) { return void onConnectError(error); }
			                            connectTo(network, first);
			                        });
			                    }
			                }
			                onConnectError(error);
			            });
			        };

			        toReturn.stop = function () {
			            stopped = true;
			        };

			        joinSession(network || websocketUrl, function (_network) {
			            network = _network;
			            // pass messages that come out of netflux into our local handler
			            if (firstConnection) {
			                firstConnection = false;

			                if (stopped) { return; }
			                var onDisconnectHandler = function (reason) {
			                    if (isIntentionallyLeaving) { return; }
			                    if (reason === "network.disconnect() called") { return; }
			                    if (config.onConnectionChange) {
			                        config.onConnectionChange({
			                            state: false
			                        });
			                        return;
			                    }
			                    if (config.onAbort) {
			                        config.onAbort({
			                            reason: reason
			                        });
			                    }
			                };
			                var onReconnectHandler = function (uid) {
			                    if (config.onConnectionChange) {
			                        config.onConnectionChange({
			                            state: true,
			                            myId: uid
			                        });
			                        var afterReconnecting = function () {
			                            initializing = true;
			                            reconnecting = true;
			                            userList.users=[];
			                            joinSession(network, connectTo);
			                        };
			                        if (config.beforeReconnecting) {
			                            config.beforeReconnecting(function (newKey, newContent) {
			                                channel = newKey;
			                                config.initialState = newContent;
			                                afterReconnecting();
			                            });
			                            return;
			                        }
			                        afterReconnecting();
			                    }
			                };
			                var onMessageHandler = function (msg, sender) { // Direct message
			                    var wchan = findChannelById(network.webChannels, channel);
			                    if(wchan) {
			                        onMessage(sender, msg, wchan, network, true);
			                    }
			                };

			                network.on('disconnect', onDisconnectHandler);
			                network.on('reconnect', onReconnectHandler);
			                network.on('message', onMessageHandler);

			                toReturn.network = network;
			                toReturn.stop = function () {
			                    if (wcObject && wcObject.stop) {
			                        wcObject.stop();
			                    }
			                    var wchan = findChannelById(network.webChannels, channel);
			                    if (wchan) {
			                        try {
			                            wchan.leave('');
			                        } catch (e) {}
			                    }
			                    network.off('disconnect', onDisconnectHandler);
			                    network.off('reconnect', onReconnectHandler);
			                    network.off('message', onMessageHandler);
			                    // TODO chainpad.kill?
			                    stopped = true;
			                };

			                network.onHistoryKeeperChange = function (todo) {
			                    historyKeeperChange.push(todo);
			                };

			            }

			            connectTo(network, true);
			        });

			        return toReturn;
			    };
			    return CPNF;
			};

			    if (module.exports) {
			        module.exports = factory(
			            requireNetfluxClient(),
			            requireNaclFast(),
			            requireNaclUtil()
			        );
			    }
			}());
		} (chainpadNetflux));
		return chainpadNetflux.exports;
	}

	var hasRequiredChainpadListmap;

	function requireChainpadListmap () {
		if (hasRequiredChainpadListmap) return chainpadListmap.exports;
		hasRequiredChainpadListmap = 1;
		(function (module) {
			(function () {
			var factory = function (Realtime) {
			    const window = globalThis;
			    var api = {};
			    var ChainPad;
			    // linter complains if this isn't defined

			    // "Proxy" is undefined in Safari : we need to use an normal object and check if there are local
			    // changes regurlarly.
			    var isFakeProxy = typeof window.Proxy === "undefined";

			    // Should have the same behaviour as
			    // https://www.npmjs.com/package/json.sortify when called with one argument
			    const isNumericalExpr = /^(0|[1-9]\d*)$/;
			    const sortKeys = obj => {
			        if (Array.isArray(obj)) {
			            return obj.map(sortKeys);
			        }
			        if (obj instanceof Object) {
			            let numeric = [];
			            let nonNumeric = [];
			            Object.keys(obj).forEach(key => {
			                if (isNumericalExpr.test(key)) {
			                    numeric.push(+key);
			                } else {
			                    nonNumeric.push(key);
			                }
			            });
			            return numeric.sort((a, b) => a - b).concat(nonNumeric.sort()).reduce((result, key) => {
			                result[key] = sortKeys(obj[key]);
			                return result;
			            }, {});
			        }
			        return obj;
			    };
			    const Sortify = (obj) => {
			        return JSON.stringify(sortKeys(obj));
			    };


			    var DeepProxy = api.DeepProxy = (function () {

			        var deepProxy = {};

			        var isArray = deepProxy.isArray = Array.isArray || function (obj) {
			            return Object.toString(obj) === '[object Array]';
			        };

			        /*  Arrays and nulls both register as 'object' when using native typeof
			            we need to distinguish them as their own types, so use this instead. */
			        var type = deepProxy.type = function (dat) {
			            return dat === null?  'null': isArray(dat)?'array': typeof(dat);
			        };

			        /*  Check if an (sub-)element in an object or an array and should be a proxy.
			            If the browser doesn't support Proxy, return false */
			        var isProxyable = deepProxy.isProxyable = function (obj, forceCheck) {
			            if (typeof forceCheck === "undefined" && isFakeProxy) { return false; }
			            return ['object', 'array'].indexOf(type(obj)) !== -1;
			        };

			        /*  Any time you set a value, check its type.
			            If that type is proxyable, make a new proxy. */
			        var setter = deepProxy.set = function (cb) {
			            return function (obj, prop, value) {
			                if (prop === 'on') {
			                    throw new Error("'on' is a reserved attribute name for realtime lists and maps");
			                }

			                if (isProxyable(value)) {
			                    // FIXME don't allow cyclic references
			                    obj[prop] = deepProxy.create(value, cb);
			                } else {
			                    obj[prop] = value;
			                }

			                cb();
			                return obj[prop] || true; // always return truthey or you have problems
			            };
			        };

			        var pathMatches = deepProxy.pathMatches = function (path, pattern) {
			            return !pattern.some(function (x, i) {
			                return x !== path[i];
			            });
			        };

			        var lengthDescending = function (a, b) { return b.pattern.length - a.pattern.length; };

			        /*  TODO implement 'off' as well.
			            change 'setter' to warn users when they attempt to set 'off'
			        */
			        var on = function(events) {
			            return function (evt, pattern, f) {
			                switch (evt) {
			                    case 'change':
			                        // pattern needs to be an array
			                        pattern = type(pattern) === 'array'? pattern: [pattern];

			                        events.change.push({
			                            cb: function (oldval, newval, path, root) {
			                                if (pathMatches(path, pattern)) {
			                                    return f(oldval, newval, path, root);
			                                }
			                            },
			                            pattern: pattern,
			                        });
			                        // sort into descending order so we evaluate in order of specificity
			                        events.change.sort(lengthDescending);

			                        break;
			                    case 'remove':
			                        pattern = type(pattern) === 'array'? pattern: [pattern];

			                        events.remove.push({
			                            cb: function (oldval, path, root) {
			                                if (pathMatches(path, pattern)) { return f(oldval, path, root); }
			                            },
			                            pattern: pattern,
			                        });

			                        events.remove.sort(lengthDescending);

			                        break;
			                    case 'ready':
			                        events.ready.push({
			                            // on('ready' has a different signature than
			                            // change and delete, so use 'pattern', not 'f'

			                            cb: function (info) {
			                                pattern(info);
			                            }
			                        });
			                        break;
			                    case 'cacheready':
			                        events.cacheready.push({
			                            cb: function (info) {
			                                // as above
			                                pattern(info);
			                            }
			                        });
			                        break;
			                    case 'disconnect':
			                        events.disconnect.push({
			                            cb: function (info) {
			                                // as above
			                                pattern(info);
			                            }
			                        });
			                        break;
			                    case 'reconnect':
			                        events.reconnect.push({
			                            cb: function (info) {
			                                // as above
			                                pattern(info);
			                            }
			                        });
			                        break;
			                    case 'create':
			                        events.create.push({
			                            cb: function (info) {
			                                pattern(info);
			                            }
			                        });
			                        break;
			                    case 'error':
			                        events.error.push({
			                            cb: function (info) {
			                                // as above
			                                pattern(info);
			                            }
			                        });
			                        break;
			                }
			                return this;
			            };
			        };

			        var getter = deepProxy.get = function () {
			            var events = {
			                cacheready: [],
			                disconnect: [],
			                reconnect: [],
			                change: [],
			                ready: [],
			                remove: [],
			                create: [],
			                error: [],
			            };

			            return function (obj, prop) {
			                if (prop === 'on') {
			                    return on(events);
			                } else if (prop === '_isProxy') {
			                    return true;
			                } else if (prop === '_events') {
			                    return events;
			                }
			                return obj[prop];
			            };
			        };

			        var deleter = deepProxy.delete = function (cb) {
			            return function (obj, prop) {
			                if (typeof(obj[prop]) === 'undefined') { return true; }
			                delete obj[prop];
			                cb();
			                return true;
			            };
			        };

			        var handlers = deepProxy.handlers = function (cb, isRoot) {
			            if (!isRoot) {
			                return {
			                    set: setter(cb),
			                    get: function (obj, prop) {
			                        if (prop === '_isProxy') {
			                            return true;
			                        }
			                        return obj[prop];
			                    },
			                    deleteProperty: deleter(cb),
			                };
			            }
			            return {
			                set: setter(cb),
			                get: getter(cb),
			                deleteProperty: deleter(cb),
			            };
			        };

			        var remoteChangeFlag = deepProxy.remoteChangeFlag = false;

			        var stringifyFakeProxy = deepProxy.stringifyFakeProxy = function (proxy) {
			            var copy = JSON.parse(Sortify(proxy));
			            delete copy._events;
			            delete copy._isProxy;
			            return Sortify(copy);
			        };

			        deepProxy.checkLocalChange = function (obj, cb) {
			            if (!isFakeProxy) { return; }
			            if (deepProxy.interval) { return; }
			            var oldObj = stringifyFakeProxy(obj);
			            deepProxy.interval = window.setInterval(function() {
			                var newObj = stringifyFakeProxy(obj);
			                if (newObj !== oldObj) {
			                    oldObj = newObj;
			                    if (remoteChangeFlag) {
			                        remoteChangeFlag = false;
			                    } else {
			                        cb();
			                    }
			                }
			            },300);
			        };

			        var create = deepProxy.create = function (obj, opt, isRoot) {
			            /*  recursively create proxies in case users do:
			                `x.a = {b: {c: 5}};

			                otherwise the inner object is not a proxy, which leads to incorrect
			                behaviour on the client that initiated the object (but not for
			                clients that receive the objects) */

			            // if the user supplied a callback, use it to create handlers
			            // this saves a bit of work in recursion
			            var methods = type(opt) === 'function'? handlers(opt, isRoot) : opt;
			            switch (type(obj)) {
			                case 'object':
			                    var keys = Object.keys(obj);
			                    keys.forEach(function (k) {
			                        if (isProxyable(obj[k]) && !obj[k]._isProxy) {
			                            obj[k] = create(obj[k], opt);
			                        }
			                    });
			                    break;
			                case 'array':
			                    obj.forEach(function (o, i) {
			                        if (isProxyable(o) && !o._isProxy) {
			                            obj[i] = create(obj[i], opt);
			                        }
			                    });
			                    break;
			                default:
			                    // if it's not an array or object, you don't need to proxy it
			                    throw new Error('attempted to make a proxy of an unproxyable object');
			            }
			            if (!isFakeProxy) {
			                if (obj._isProxy) {
			                    return obj;
			                }
			                return new window.Proxy(obj, methods);
			            }

			            var proxy = JSON.parse(JSON.stringify(obj));

			            if (isRoot) {
			                var events = {
			                    cacheready: [],
			                    disconnect: [],
			                    reconnect: [],
			                    change: [],
			                    ready: [],
			                    remove: [],
			                    create: [],
			                    error: []
			                };
			                proxy.on = on(events);
			                proxy._events = events;
			            }
			            return proxy;
			        };

			        // onChange(path, key, root, oldval, newval)
			        var onChange = function (path, key, root, oldval, newval) {
			            var P = path.slice(0);
			            P.push(key);

			            /*  returning false in your callback terminates 'bubbling up'
			                we can accomplish this with Array.some because we've presorted
			                listeners by the specificity of their path
			            */
			            root._events.change.some(function (handler) {
			                return handler.cb(oldval, newval, P, root) === false;
			            });
			        };

			        var find = deepProxy.find = function (map, path) {
			            var l = path.length;
			            for (var i = 0; i < l; i++) {
			                if (typeof(map[path[i]]) === 'undefined') { return; }
			                map = map[path[i]];
			            }
			            return map;
			        };

			        var onRemove = function (path, key, root, old, top) {
			            var newpath = path.concat(key);
			            var X = find(root, newpath);

			            var t_X = type(X);

			            /*  TODO 'find' is correct but unnecessarily expensive.
			                optimize it. */

			            switch (t_X) {
			                case 'array':

			                    if (top) {
			                        // the top of an onremove should emit an onchange instead
			                        onChange(path, key, root, old, undefined);// no newval since it's a deletion
			                    } else {
			                        root._events.remove.forEach(function (handler) {
			                            return handler.cb(X, newpath, root);
			                        });
			                    }
			                    // remove all of the array's children
			                    X.forEach(function (x, i) {
			                        onRemove(newpath, i, root);
			                    });

			                    break;
			                case 'object':
			                    if (top) {
			                        onChange(path, key, root, old, undefined);// no newval since it's a deletion
			                    } else {
			                        root._events.remove.forEach(function (handler) {
			                            return handler.cb(X, newpath, root, old, false);
			                        });
			                    }
			                    // remove all of the object's children
			                    Object.keys(X).forEach(function (key) {
			                        onRemove(newpath, key, root, X[key], false);
			                    });

			                    break;
			                default:
			                    root._events.remove.forEach(function (handler) {
			                        return handler.cb(X, newpath, root);
			                    });
			                    break;
			            }
			        };

			        /*  compare a new object 'B' against an existing proxy object 'A'
			            provide a unary function 'f' for the purpose of constructing new
			            deep proxies from regular objects and arrays.

			            Supply the path as you recurse, for the purpose of emitting events
			            attached to particular paths within the complete structure.

			            Operates entirely via side effects on 'A'
			        */
			        var objects = deepProxy.objects = function (A, B, f, path, root) {
			            var Akeys = Object.keys(A);
			            var Bkeys = Object.keys(B);

			            /*  iterating over the keys in B will tell you if a new key exists
			                it will not tell you if a key has been removed.
			                to accomplish that you will need to iterate over A's keys
			            */

			            /*  TODO return a truthy or falsey value (in 'objects' and 'arrays')
			                so that we have some measure of whether an object or array changed
			                (from the higher level in the tree, rather than doing everything
			                at the leaf level).

			                bonus points if you can defer events until the complete diff has
			                finished (collect them into an array or something, and simplify
			                the event if possible)
			            */

			            Bkeys.forEach(function (b) {
			                var t_b = type(B[b]);
			                var old = A[b];

			                if (Akeys.indexOf(b) === -1) {
			                    // there was an insertion

			                    // mind the fallthrough behaviour
			                    switch (t_b) {
			                        case 'undefined':
			                            // umm. this should never happen?
			                            throw new Error("undefined type has key. this shouldn't happen?");
			                        case 'array':
			                        case 'object':
			                            A[b] = f(B[b]);
			                            break;
			                        default:
			                            A[b] = B[b];
			                    }

			                    // insertions are a change

			                    // onChange(path, key, root, oldval, newval)
			                    onChange(path, b, root, old, B[b]);
			                    return;
			                }

			                // else the key already existed
			                var t_a = type(A[b]);
			                if (t_a !== t_b) {
			                    // its type changed!
			                    console.log("type changed from [%s] to [%s]", t_a, t_b);
			                    switch (t_b) {
			                        case 'undefined':
			                            throw new Error("first pass should never reveal undefined keys");
			                        case 'array':
			                            A[b] = f(B[b]);
			                            // make a new proxy
			                            break;
			                        case 'object':
			                            A[b] = f(B[b]);
			                            // make a new proxy
			                            break;
			                        default:
			                            // all other datatypes just require assignment.
			                            A[b] = B[b];
			                            break;
			                    }

			                    // type changes always mean a change happened
			                    onChange(path, b, root, old, B[b]);
			                    return;
			                }

			                // values might have changed, if not types
			                if (['array', 'object'].indexOf(t_a) === -1) {
			                    // it's not an array or object, so we can do deep equality
			                    if (A[b] !== B[b]) {
			                        // not equal, so assign
			                        A[b] = B[b];

			                        onChange(path, b, root, old, B[b]);
			                    }
			                    return;
			                }

			                // else it's an array or object
			                var nextPath = path.slice(0).concat(b);
			                if (t_a === 'object') {
			                    // it's an object
			                    objects.call(root, A[b], B[b], f, nextPath, root);
			                } else {
			                    // it's an array
			                    deepProxy.arrays.call(root, A[b], B[b], f, nextPath, root);
			                }
			            });
			            Akeys.forEach(function (a) {
			                var old = A[a];

			                if (a === "on" || a === "_events") { return; }

			                // the key was deleted
			                if (Bkeys.indexOf(a) === -1 || type(B[a]) === 'undefined') {
			                    onRemove(path, a, root, old, true);
			                    delete A[a];
			                }
			            });

			            return;
			        };

			        var arrays = deepProxy.arrays = function (A, B, f, path, root) {
			            var l_A = A.length;
			            var l_B = B.length;

			            if (l_A !== l_B) {
			                // B is longer than Aj
			                // there has been an insertion

			                // OR

			                // A is longer than B
			                // there has been a deletion

			                B.forEach(function (b, i) {
			                    var t_a = type(A[i]);
			                    var t_b = type(b);

			                    var old = A[i];

			                    if (t_a !== t_b) {
			                        // type changes are always destructive
			                        // that's good news because destructive is easy
			                        switch (t_b) {
			                            case 'undefined':
			                                throw new Error('this should never happen');
			                            case 'object':
			                                A[i] = f(b);
			                                break;
			                            case 'array':
			                                A[i] = f(b);
			                                break;
			                            default:
			                                A[i] = b;
			                                break;
			                        }

			                        // path, key, root object, oldvalue, newvalue
			                        onChange(path, i, root, old, b);
			                    } else {
			                        // same type
			                        var nextPath = path.slice(0).concat(i);

			                        switch (t_b) {
			                            case 'object':
			                                objects.call(root, A[i], b, f, nextPath, root);
			                                break;
			                            case 'array':
			                                if (arrays.call(root, A[i], b, f, nextPath, root)) {
			                                    onChange(path, i, root, old, b);
			                                }
			                                break;
			                            default:
			                                if (b !== A[i]) {
			                                    A[i] = b;
			                                    onChange(path, i, root, old, b);
			                                }
			                                break;
			                        }
			                    }
			                });

			                if (l_A > l_B) {
			                    // A was longer than B, so there have been deletions
			                    var i = l_B;
			                    var old;

			                    for (; i <= l_B; i++) {
			                        // recursively delete
			                        old = A[i];

			                        onRemove(path, i, root, old, true);
			                    }
			                    // cool
			                }

			                A.length = l_B;
			                return;
			            }

			            // else they are the same length, iterate over their values
			            A.forEach(function (a, i) {
			                var t_a = type(a);
			                var t_b = type(B[i]);

			                var old = a;

			                // they have different types
			                if (t_a !== t_b) {
			                    switch (t_b) {
			                        case 'undefined':
			                            onRemove(path, i, root, old, true);
			                            break;

			                    // watch out for fallthrough behaviour
			                        // if it's an object or array, create a proxy
			                        case 'object':
			                        case 'array':
			                            A[i] = f(B[i]);
			                            break;
			                        default:
			                            A[i] = B[i];
			                            break;
			                    }

			                    onChange(path, i, root, old, B[i]);
			                    return;
			                }

			                // they are the same type, clone the paths array and push to it
			                var nextPath = path.slice(0).concat(i);

			                // same type
			                switch (t_b) {
			                    case 'undefined':
			                        throw new Error('existing key had type `undefined`. this should never happen');
			                    case 'object':
			                        if (objects.call(root, A[i], B[i], f, nextPath, root)) {
			                            onChange(path, i, root, old, B[i]);
			                        }
			                        break;
			                    case 'array':
			                        if (arrays.call(root, A[i], B[i], f, nextPath, root)) {
			                            onChange(path, i, root, old, B[i]);
			                        }
			                        break;
			                    default:
			                        if (A[i] !== B[i]) {
			                            A[i] = B[i];
			                            onChange(path, i, root, old, B[i]);
			                        }
			                        break;
			                }
			            });
			            return;
			        };

			        deepProxy.update = function (A, B, cb) {
			            var t_A = type(A);
			            var t_B = type(B);

			            if (t_A !== t_B) {
			                throw new Error("Proxy updates can't result in type changes");
			            }

			            switch (t_B) {
			                /* use .call so you can supply a different `this` value */
			                case 'array':
			                    arrays.call(A, A, B, function (obj) {
			                        return create(obj, cb);
			                    }, [], A);
			                    break;
			                case 'object':
			                //   arrays.call(this, A   , B   , f, path    , root)
			                    objects.call(A, A, B, function (obj) {
			                        return create(obj, cb);
			                    }, [], A);
			                    break;
			                default:
			                    throw new Error("unsupported realtime datatype:" + t_B);
			            }
			        };

			        return deepProxy;
			    }());

			    api.create = function (cfg) {
			        /* validate your inputs before proceeding */

			        if (!DeepProxy.isProxyable(cfg.data, true)) {
			            throw new Error('unsupported datatype: '+ DeepProxy.type(cfg.data));
			        }

			        ChainPad = cfg.ChainPad || window.ChainPad;
			        if (typeof(ChainPad.SmartJSONTransformer) !== 'function') {
			            throw new Error("Please update ChainPad");
			        }

			        /* Support old-style configuration and new-style */
			        if (cfg.classic && !cfg.crypto) {
			            // complain and stub
			            console.error("[chainpad-listmap] no crypto module provided. messages will not be encrypted");
			            cfg.crypto = {
			                encrypt: function (msg) {
			                    return msg;
			                },
			                decrypt: function (msg) {
			                    return msg;
			                }
			            };
			        }

			        var readOnly = cfg.readOnly;

			        var config = {
			            initialState: Sortify(cfg.data),
			            patchTransformer: ChainPad.SmartJSONTransformer,
			            validateContent: cfg.validateContent || function (content) {
			                try {
			                    JSON.parse(content);
			                    return true;
			                } catch (e) {
			                    console.log(content);
			                    console.error("Failed to parse, rejecting patch");
			                    return false;
			                }
			            },
			            readOnly: cfg.readOnly,
			            userName: cfg.userName || 'listmap',
			            Cache: cfg.Cache,
			            logLevel: typeof(cfg.logLevel) === 'undefined'? 0: cfg.logLevel,
			        };

			        if (cfg.classic) {
			            config.channel = cfg.channel;
			            config.crypto = cfg.crypto;
			            config.network = cfg.network;
			            config.websocketURL = cfg.websocketURL;
			            config.metadata = cfg.metadata || {
			                validateKey: cfg.validateKey,
			                owners: cfg.owners,
			                expire: cfg.expire
			            };
			            config.onRejected = cfg.onRejected;
			        }

			        var rt = {};
			        rt.metadata = {};

			        var realtime;

			        var proxy;

			        var initializing = true;
			        var ready = false;

			        var localTo;

			        var stringifier = isFakeProxy? DeepProxy.stringifyFakeProxy: Sortify;
			        var onLocalFollowUp = function () {
			            var strung = stringifier(proxy);
			            try {
			                realtime.contentUpdate(strung);
			            } catch (e) {
			                proxy._events.error.forEach(function (handler) {
			                    handler.cb({
			                        type: 'CHAINPAD',
			                        error: e.message,
			                    });
			                });
			            }
			            // try harder
			            // if (realtime.getUserDoc() !== strung) { realtime.contentUpdate(strung); }
			            // onLocal
			            if (cfg.onLocal) { cfg.onLocal(); }
			        };

			        var onLocal = config.onLocal = function (remote) {
			            if (initializing) { return; }
			            if (readOnly) { return; }
			            clearTimeout(localTo);
			            if (remote) { return void onLocalFollowUp(); }
			            localTo = setTimeout(onLocalFollowUp);
			        };

			        var setterCb = function () {
			            if (!DeepProxy.remoteChangeFlag) {
			                onLocal();
			            }
			        };

			        proxy = DeepProxy.create(cfg.data, setterCb, true);

			        config.onInit = function (info) {
			            proxy._events.create.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        config.onCacheReady = function (info) {
			            if (!realtime || realtime !== info.realtime) {
			                realtime = rt.realtime = info.realtime;
			            }


			            var userDoc = realtime.getUserDoc();
			            var parsed = JSON.parse(userDoc);
			            DeepProxy.update(proxy, parsed, setterCb);
			            DeepProxy.checkLocalChange(proxy, onLocal);

			            if (ready) { return; }

			            proxy._events.cacheready.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        var idx = 0;
			        config.onReady = function (info) {
			            idx = -1;
			            if (ready) {
			                // never call ready more than once
			                initializing = false;
			                config.onRemote();
			                proxy._events.reconnect.forEach(function (handler) {
			                    handler.cb(info);
			                });
			                return;
			            }
			            if (!realtime || realtime !== info.realtime) {
			                realtime = rt.realtime = info.realtime;
			            }

			            rt.metadata = info.metadata;

			            var userDoc = realtime.getUserDoc();
			            var parsed = JSON.parse(userDoc);

			            DeepProxy.update(proxy, parsed, setterCb);

			            DeepProxy.checkLocalChange(proxy, onLocal);

			            initializing = false;
			            ready = true;

			            proxy._events.ready.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        config.onRemote = function (/*info*/) {
			            if (initializing) { return; }
			            var userDoc = realtime.getUserDoc();
			            var parsed = JSON.parse(userDoc);

			            DeepProxy.remoteChangeFlag = true;
			            DeepProxy.update(proxy, parsed, setterCb);
			            DeepProxy.remoteChangeFlag = false;
			        };

			        config.onMessage = function () {
			            if (idx === -1) { return; }
			            if (cfg.updateProgress) {
			                cfg.updateProgress({
			                    progress: idx++
			                });
			            }
			        };

			        config.onAbort = function (info) {
			            proxy._events.disconnect.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        config.onConnectionChange = function (info) {
			            if (info.state) { // reconnect
			                initializing = true;
			                return;
			            }
			            // disconnected
			            proxy._events.disconnect.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        config.onMetadataUpdate = function (metadata) {
			            rt.metadata = metadata;
			            if (typeof(cfg.onMetadataUpdate) === "function") {
			                cfg.onMetadataUpdate(metadata);
			            }
			        };

			        config.onError = function (info) {
			            proxy._events.error.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        config.onChannelError = function (info) {
			            proxy._events.error.forEach(function (handler) {
			                handler.cb(info);
			            });
			        };

			        /*  Listmap support two configuration modes:
			                Sframe: for use within a sandboxed iframe
			                Classic: supporting our original use-case */
			        if (cfg.common && typeof(cfg.common.startRealtime) === 'function') {
			            // Sframe mode
			            realtime = rt.cpCnInner = cfg.common.startRealtime(config);
			        } else {
			            rt = Realtime.start(config);
			        }

			        rt.proxy = proxy;
			        rt.realtime = realtime;

			        // Change readOnly state in listmap and chainpad netflux
			        var _setReadOnly = rt.setReadOnly;
			        rt.setReadOnly = function (state, crypto) {
			            readOnly = state;
			            if (_setReadOnly) {
			                _setReadOnly(state, crypto);
			            }
			        };

			        return rt;
			    };

			    return api;
			};
			    if (module.exports) {
			        module.exports = factory(requireChainpadNetflux());
			    }
			}());
		} (chainpadListmap));
		return chainpadListmap.exports;
	}

	var chainpadListmapExports = requireChainpadListmap();
	var Listmap = /*@__PURE__*/getDefaultExportFromCjs(chainpadListmapExports);

	var chainpad_dist = {exports: {}};

	var hasRequiredChainpad_dist;

	function requireChainpad_dist () {
		if (hasRequiredChainpad_dist) return chainpad_dist.exports;
		hasRequiredChainpad_dist = 1;
		(function (module, exports) {
			(function(){
			var r=function(){var e="function"==typeof commonjsRequire&&commonjsRequire,r=function(i,o,u){o||(o=0);var n=r.resolve(i,o),t=r.m[o][n];if(!t&&e){if(t=e(n))return t}else if(t&&t.c&&(o=t.c,n=t.m,t=r.m[o][t.m],!t))throw new Error('failed to require "'+n+'" from '+o);if(!t)throw new Error('failed to require "'+i+'" from '+u);return t.exports||(t.exports={},t.call(t.exports,t,t.exports,r.relative(n,o))),t.exports};return r.resolve=function(e,n){var i=e,t=e+".js",o=e+"/index.js";return r.m[n][t]&&t?t:r.m[n][o]&&o?o:i},r.relative=function(e,t){return function(n){if("."!=n.charAt(0))return r(n,t,e);var o=e.split("/"),f=n.split("/");o.pop();for(var i=0;i<f.length;i++){var u=f[i];".."==u?o.pop():"."!=u&&o.push(u);}return r(o.join("/"),t,e)}},r}();r.m = [];
			r.m[0] = {
			"fast-diff": {"c":1,"m":"diff.js"},
			"Diff.js": function(module, exports, require){

			var FastDiff = require('fast-diff');

			var transform = function (matches) {
			    var out = [];
			    var offset = 0;
			    var first = true;
			    var current = {
			        offset: 0,
			        toInsert: "",
			        toRemove: 0,
			        type: "Operation"
			    };
			    matches.forEach(function (el, i) {
			        if (el[0] === 0) {
			            if (!first) {
			                out.push(current);
			                offset = current.offset + current.toRemove;
			                current = {
			                    offset: offset,
			                    toInsert: "",
			                    toRemove: 0,
			                    type: "Operation"
			                };
			            }
			            offset += el[1].length;
			            current.offset = offset;
			        } else if (el[0] === 1) {
			            current.toInsert = el[1];
			        } else {
			            current.toRemove = el[1].length;
			        }
			        if (i === matches.length - 1 && el[0] !== 0) {
			            out.push(current);
			        }
			        if (first) { first = false; }
			    });

			    return out;
			};
			module.exports.diff = function (oldS /*:string*/, newS /*:string*/) {
			    return transform(FastDiff(oldS, newS));
			};


			},
			"Patch.js": function(module, exports, require){
			var Common = require('./Common');
			var Operation = require('./Operation');
			var Sha = require('./sha256');

			var Patch = module.exports;

			/*::
			import type {
			    Operation_t,
			    Operation_Packed_t,
			    Operation_Simplify_t,
			    Operation_Transform_t
			} from './Operation';
			import type { Sha256_t } from './sha256';
			export type Patch_t = {
			    type: 'Patch',
			    operations: Array<Operation_t>,
			    parentHash: Sha256_t,
			    isCheckpoint: boolean,
			    mut: {
			        inverseOf: ?Patch_t,
			    }
			};
			export type Patch_Packed_t = Array<Operation_Packed_t|Sha256_t>;
			export type Patch_Transform_t = (
			    toTransform:Array<Operation_t>,
			    transformBy:Array<Operation_t>,
			    state0:string
			) => Array<Operation_t>;
			*/

			var create = Patch.create = function (parentHash /*:Sha256_t*/, isCheckpoint /*:?boolean*/) {
			    var out = Object.freeze({
			        type: 'Patch',
			        operations: [],
			        parentHash: parentHash,
			        isCheckpoint: !!isCheckpoint,
			        mut: {
			            inverseOf: undefined
			        }
			    });
			    if (isCheckpoint) {
			        out.mut.inverseOf = out;
			    }
			    return out;
			};

			var check = Patch.check = function (patch /*:any*/, docLength_opt /*:?number*/) /*:Patch_t*/ {
			    Common.assert(patch.type === 'Patch');
			    Common.assert(Array.isArray(patch.operations));
			    Common.assert(/^[0-9a-f]{64}$/.test(patch.parentHash));
			    for (var i = patch.operations.length - 1; i >= 0; i--) {
			        Operation.check(patch.operations[i], docLength_opt);
			        if (i > 0) {
			            Common.assert(!Operation.shouldMerge(patch.operations[i], patch.operations[i-1]));
			        }
			        if (typeof(docLength_opt) === 'number') {
			            docLength_opt += Operation.lengthChange(patch.operations[i]);
			        }
			    }
			    if (patch.isCheckpoint) {
			        Common.assert(patch.operations.length === 1);
			        Common.assert(patch.operations[0].offset === 0);
			        if (typeof(docLength_opt) === 'number') {
			            Common.assert(!docLength_opt || patch.operations[0].toRemove === docLength_opt);
			        }
			    }
			    return patch;
			};

			Patch.toObj = function (patch /*:Patch_t*/) {
			    if (Common.PARANOIA) { check(patch); }
			    var out /*:Array<Operation_Packed_t|Sha256_t>*/ = new Array(patch.operations.length+1);
			    var i;
			    for (i = 0; i < patch.operations.length; i++) {
			        out[i] = Operation.toObj(patch.operations[i]);
			    }
			    out[i] = patch.parentHash;
			    return out;
			};

			Patch.fromObj = function (obj /*:Patch_Packed_t*/, isCheckpoint /*:?boolean*/) {
			    Common.assert(Array.isArray(obj) && obj.length > 0);
			    var patch = create(Sha.check(obj[obj.length-1]), isCheckpoint);
			    var i;
			    for (i = 0; i < obj.length-1; i++) {
			        patch.operations[i] = Operation.fromObj(obj[i]);
			    }
			    if (Common.PARANOIA) { check(patch); }
			    return patch;
			};

			var hash = function (text) {
			    return Sha.hex_sha256(text);
			};

			var addOperation = Patch.addOperation = function (patch /*:Patch_t*/, op /*:Operation_t*/) {
			    if (Common.PARANOIA) {
			        check(patch);
			        Operation.check(op);
			    }
			    for (var i = 0; i < patch.operations.length; i++) {
			        if (Operation.shouldMerge(patch.operations[i], op)) {
			            var maybeOp = Operation.merge(patch.operations[i], op);
			            patch.operations.splice(i,1);
			            if (maybeOp === null) { return; }
			            op = maybeOp;
			            i--;
			        } else {
			            var out = Operation.rebase(patch.operations[i], op);
			            if (out === op) {
			                // op could not be rebased further, insert it here to keep the list ordered.
			                patch.operations.splice(i,0,op);
			                return;
			            } else {
			                op = out;
			                // op was rebased, try rebasing it against the next operation.
			            }
			        }
			    }
			    patch.operations.push(op);
			    if (Common.PARANOIA) { check(patch); }
			};

			Patch.createCheckpoint = function (
			    parentContent /*:string*/,
			    checkpointContent /*:string*/,
			    parentContentHash_opt /*:?string*/)
			{
			    var op = Operation.create(0, parentContent.length, checkpointContent);
			    if (Common.PARANOIA && parentContentHash_opt) {
			        Common.assert(parentContentHash_opt === hash(parentContent));
			    }
			    parentContentHash_opt = parentContentHash_opt || hash(parentContent);
			    var out = create(parentContentHash_opt, true);
			    out.operations[0] = op;
			    return out;
			};

			var clone = Patch.clone = function (patch /*:Patch_t*/) {
			    if (Common.PARANOIA) { check(patch); }
			    var out = create(patch.parentHash, patch.isCheckpoint);
			    for (var i = 0; i < patch.operations.length; i++) {
			        out.operations[i] = patch.operations[i];
			    }
			    return out;
			};

			Patch.merge = function (oldPatch /*:Patch_t*/, newPatch /*:Patch_t*/) {
			    if (Common.PARANOIA) {
			        check(oldPatch);
			        check(newPatch);
			    }
			    if (oldPatch.isCheckpoint) {
			        Common.assert(newPatch.parentHash === oldPatch.parentHash);
			        if (newPatch.isCheckpoint) {
			            return create(oldPatch.parentHash);
			        }
			        return clone(newPatch);
			    } else if (newPatch.isCheckpoint) {
			        return clone(oldPatch);
			    }
			    oldPatch = clone(oldPatch);
			    for (var i = newPatch.operations.length-1; i >= 0; i--) {
			        addOperation(oldPatch, newPatch.operations[i]);
			    }
			    return oldPatch;
			};

			Patch.apply = function (patch /*:Patch_t*/, doc /*:string*/)
			{
			    if (Common.PARANOIA) {
			        check(patch);
			        Common.assert(typeof(doc) === 'string');
			        Common.assert(Sha.hex_sha256(doc) === patch.parentHash);
			    }
			    var newDoc = doc;
			    for (var i = patch.operations.length-1; i >= 0; i--) {
			        newDoc = Operation.apply(patch.operations[i], newDoc);
			    }
			    return newDoc;
			};

			Patch.lengthChange = function (patch /*:Patch_t*/)
			{
			    if (Common.PARANOIA) { check(patch); }
			    var out = 0;
			    for (var i = 0; i < patch.operations.length; i++) {
			        out += Operation.lengthChange(patch.operations[i]);
			    }
			    return out;
			};

			Patch.invert = function (patch /*:Patch_t*/, doc /*:string*/)
			{
			    if (Common.PARANOIA) {
			        check(patch);
			        Common.assert(typeof(doc) === 'string');
			        Common.assert(Sha.hex_sha256(doc) === patch.parentHash);
			    }
			    var newDoc = doc;
			    var operations = new Array(patch.operations.length);
			    for (var i = patch.operations.length-1; i >= 0; i--) {
			        operations[i] = Operation.invert(patch.operations[i], newDoc);
			        newDoc = Operation.apply(patch.operations[i], newDoc);
			    }
			    var opOffsets = new Array(patch.operations.length);
			    (function () {
			        for (var i = operations.length-1; i >= 0; i--) {
			            opOffsets[i] = operations[i].offset;
			            for (var j = i - 1; j >= 0; j--) {
			                opOffsets[i] += operations[j].toRemove - operations[j].toInsert.length;
			            }
			        }
			    }());
			    var rpatch = create(Sha.hex_sha256(newDoc), patch.isCheckpoint);
			    rpatch.operations.splice(0, rpatch.operations.length);
			    for (var j = 0; j < operations.length; j++) {
			        rpatch.operations[j] =
			            Operation.create(opOffsets[j], operations[j].toRemove, operations[j].toInsert);
			    }
			    if (Common.PARANOIA) { check(rpatch); }
			    return rpatch;
			};

			Patch.simplify = function (
			    patch /*:Patch_t*/,
			    doc /*:string*/,
			    operationSimplify /*:Operation_Simplify_t*/ )
			{
			    if (Common.PARANOIA) {
			        check(patch);
			        Common.assert(typeof(doc) === 'string');
			        Common.assert(Sha.hex_sha256(doc) === patch.parentHash);
			    }
			    var spatch = create(patch.parentHash);
			    var newDoc = doc;
			    var outOps = [];
			    var j = 0;
			    for (var i = patch.operations.length-1; i >= 0; i--) {
			        var outOp = operationSimplify(patch.operations[i], newDoc, Operation.simplify);
			        if (outOp) {
			            newDoc = Operation.apply(outOp, newDoc);
			            outOps[j++] = outOp;
			        }
			    }
			    Array.prototype.push.apply(spatch.operations, outOps.reverse());
			    if (!spatch.operations[0]) {
			        spatch.operations.shift();
			    }
			    if (Common.PARANOIA) {
			        check(spatch);
			    }
			    return spatch;
			};

			Patch.equals = function (patchA /*:Patch_t*/, patchB /*:Patch_t*/) {
			    if (patchA.operations.length !== patchB.operations.length) { return false; }
			    for (var i = 0; i < patchA.operations.length; i++) {
			        if (!Operation.equals(patchA.operations[i], patchB.operations[i])) { return false; }
			    }
			    return true;
			};

			var isCheckpointOp = function (op, text) {
			    return op.offset === 0 && op.toRemove === text.length && op.toInsert === text;
			};

			Patch.transform = function (
			    toTransform /*:Patch_t*/,
			    transformBy /*:Patch_t*/,
			    doc /*:string*/,
			    patchTransformer /*:Patch_Transform_t*/ )
			{
			    if (Common.PARANOIA) {
			        check(toTransform, doc.length);
			        check(transformBy, doc.length);
			        if (Sha.hex_sha256(doc) !== toTransform.parentHash) { throw new Error("wrong hash"); }
			    }
			    if (toTransform.parentHash !== transformBy.parentHash) { throw new Error(); }

			    var afterTransformBy = Patch.apply(transformBy, doc);
			    var out = create(transformBy.mut.inverseOf
			        ? transformBy.mut.inverseOf.parentHash
			        : Sha.hex_sha256(afterTransformBy),
			        toTransform.isCheckpoint
			    );

			    if (transformBy.operations.length === 0) { return clone(toTransform); }
			    if (toTransform.operations.length === 0) {
			        if (toTransform.isCheckpoint) { throw new Error(); }
			        return out;
			    }

			    if (toTransform.isCheckpoint ||
			        (toTransform.operations.length === 1 && isCheckpointOp(toTransform.operations[0], doc)))
			    {
			        throw new Error("Attempting to transform a checkpoint, this should not happen");
			    }

			    if (transformBy.operations.length === 1 && isCheckpointOp(transformBy.operations[0], doc)) {
			        if (!transformBy.isCheckpoint) { throw new Error(); }
			        return toTransform;
			    }

			    if (transformBy.isCheckpoint) { throw new Error(); }

			    var ops = patchTransformer(toTransform.operations, transformBy.operations, doc);
			    Array.prototype.push.apply(out.operations, ops);

			    if (Common.PARANOIA) {
			        check(out, afterTransformBy.length);
			    }

			    return out;
			};

			Patch.random = function (doc /*:string*/, opCount /*:?number*/) {
			    Common.assert(typeof(doc) === 'string');
			    opCount = opCount || (Math.floor(Math.random() * 30) + 1);
			    var patch = create(Sha.hex_sha256(doc));
			    var docLength = doc.length;
			    while (opCount-- > 0) {
			        var op = Operation.random(docLength);
			        docLength += Operation.lengthChange(op);
			        addOperation(patch, op);
			    }
			    check(patch);
			    return patch;
			};

			Object.freeze(module.exports);

			},
			"SHA256.js": function(module, exports, require){
			/* A JavaScript implementation of the Secure Hash Algorithm, SHA-256
			 * Version 0.3 Copyright Angel Marin 2003-2004 - http://anmar.eu.org/
			 * Distributed under the BSD License
			 * Some bits taken from Paul Johnston's SHA-1 implementation
			 */
			(function () {
			    var chrsz = 8;  /* bits per input character. 8 - ASCII; 16 - Unicode  */
			    function safe_add (x, y) {
			        var lsw = (x & 0xFFFF) + (y & 0xFFFF);
			        var msw = (x >> 16) + (y >> 16) + (lsw >> 16);
			        return (msw << 16) | (lsw & 0xFFFF);
			    }
			    function S (X, n) {return ( X >>> n ) | (X << (32 - n));}
			    function R (X, n) {return ( X >>> n );}
			    function Ch(x, y, z) {return ((x & y) ^ ((~x) & z));}
			    function Maj(x, y, z) {return ((x & y) ^ (x & z) ^ (y & z));}
			    function Sigma0256(x) {return (S(x, 2) ^ S(x, 13) ^ S(x, 22));}
			    function Sigma1256(x) {return (S(x, 6) ^ S(x, 11) ^ S(x, 25));}
			    function Gamma0256(x) {return (S(x, 7) ^ S(x, 18) ^ R(x, 3));}
			    function Gamma1256(x) {return (S(x, 17) ^ S(x, 19) ^ R(x, 10));}
			    function newArray (n) {
			        var a = [];
			        for (;n>0;n--) {
			            a.push(undefined);
			        }
			        return a;
			    }
			    function core_sha256 (m, l) {
			        var K = [0x428A2F98,0x71374491,0xB5C0FBCF,0xE9B5DBA5,0x3956C25B,0x59F111F1,0x923F82A4,0xAB1C5ED5,0xD807AA98,0x12835B01,0x243185BE,0x550C7DC3,0x72BE5D74,0x80DEB1FE,0x9BDC06A7,0xC19BF174,0xE49B69C1,0xEFBE4786,0xFC19DC6,0x240CA1CC,0x2DE92C6F,0x4A7484AA,0x5CB0A9DC,0x76F988DA,0x983E5152,0xA831C66D,0xB00327C8,0xBF597FC7,0xC6E00BF3,0xD5A79147,0x6CA6351,0x14292967,0x27B70A85,0x2E1B2138,0x4D2C6DFC,0x53380D13,0x650A7354,0x766A0ABB,0x81C2C92E,0x92722C85,0xA2BFE8A1,0xA81A664B,0xC24B8B70,0xC76C51A3,0xD192E819,0xD6990624,0xF40E3585,0x106AA070,0x19A4C116,0x1E376C08,0x2748774C,0x34B0BCB5,0x391C0CB3,0x4ED8AA4A,0x5B9CCA4F,0x682E6FF3,0x748F82EE,0x78A5636F,0x84C87814,0x8CC70208,0x90BEFFFA,0xA4506CEB,0xBEF9A3F7,0xC67178F2];
			        var HASH = [0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A, 0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19];
			        var W = newArray(64);
			        var a, b, c, d, e, f, g, h, i, j;
			        var T1, T2;
			        /* append padding */
			        m[l >> 5] |= 0x80 << (24 - l % 32);
			        m[((l + 64 >> 9) << 4) + 15] = l;
			        for ( var i = 0; i<m.length; i+=16 ) {
			            a = HASH[0]; b = HASH[1]; c = HASH[2]; d = HASH[3];
			            e = HASH[4]; f = HASH[5]; g = HASH[6]; h = HASH[7];
			            for ( var j = 0; j<64; j++) {
			                if (j < 16) {
			                    W[j] = m[j + i];
			                } else {
			                    W[j] = safe_add(safe_add(safe_add(Gamma1256(
			                        W[j - 2]), W[j - 7]), Gamma0256(W[j - 15])), W[j - 16]);
			                }
			                T1 = safe_add(safe_add(safe_add(
			                    safe_add(h, Sigma1256(e)), Ch(e, f, g)), K[j]), W[j]);
			                T2 = safe_add(Sigma0256(a), Maj(a, b, c));
			                h = g; g = f; f = e; e = safe_add(d, T1);
			                d = c; c = b; b = a; a = safe_add(T1, T2);
			            }
			            HASH[0] = safe_add(a, HASH[0]); HASH[1] = safe_add(b, HASH[1]);
			            HASH[2] = safe_add(c, HASH[2]); HASH[3] = safe_add(d, HASH[3]);
			            HASH[4] = safe_add(e, HASH[4]); HASH[5] = safe_add(f, HASH[5]);
			            HASH[6] = safe_add(g, HASH[6]); HASH[7] = safe_add(h, HASH[7]);
			        }
			        return HASH;
			    }
			    function str2binb (str) {
			        var bin = Array();
			        var mask = (1 << chrsz) - 1;
			        for(var i = 0; i < str.length * chrsz; i += chrsz)
			            bin[i>>5] |= (str.charCodeAt(i / chrsz) & mask) << (24 - i%32);
			        return bin;
			    }
			    function binb2hex (binarray) {
			        var hex_tab = "0123456789abcdef";
			        var str = "";
			        for (var i = 0; i < binarray.length * 4; i++) {
			            str += hex_tab.charAt((binarray[i>>2] >> ((3 - i%4)*8+4)) & 0xF) +
			                hex_tab.charAt((binarray[i>>2] >> ((3 - i%4)*8  )) & 0xF);
			        }
			        return str;
			    }
			    function hex_sha256(s){
			        return binb2hex(core_sha256(str2binb(s),s.length * chrsz));
			    }
			    module.exports.hex_sha256 = hex_sha256;
			}());

			},
			"Common.js": function(module, exports, require){

			module.exports.global = (function () {
			    if (typeof(self) !== 'undefined') { return self; }
			    if (typeof(commonjsGlobal) !== 'undefined') { return commonjsGlobal; }
			    if (typeof(window) !== 'undefined') { return window; }
			    throw new Error("no self, nor global, nor window");
			}());

			var cfg = function (name) {
			    if (typeof(localStorage) !== 'undefined' && localStorage[name]) {
			        return localStorage[name];
			    }
			    // flow thinks global may be undefined
			    return module.exports.global[name];
			};

			var PARANOIA = module.exports.PARANOIA = cfg("ChainPad_PARANOIA");

			/* Good testing but slooooooooooow */
			module.exports.VALIDATE_ENTIRE_CHAIN_EACH_MSG = cfg("ChainPad_VALIDATE_ENTIRE_CHAIN_EACH_MSG");

			/* throw errors over non-compliant messages which would otherwise be treated as invalid */
			module.exports.TESTING = cfg("ChainPad_TESTING");

			module.exports.assert = function (expr /*:any*/) {
			    if (!expr) { throw new Error("Failed assertion"); }
			};

			module.exports.isUint = function (integer /*:number*/) {
			    return (typeof(integer) === 'number') &&
			        (Math.floor(integer) === integer) &&
			        (integer >= 0);
			};

			module.exports.randomASCII = function (length /*:number*/) {
			    var content = [];
			    for (var i = 0; i < length; i++) {
			        content[i] = String.fromCharCode( Math.floor(Math.random()*256) % 57 + 65 );
			    }
			    return content.join('');
			};

			module.exports.strcmp = function (a /*:string*/, b /*:string*/) {
			    if (PARANOIA && typeof(a) !== 'string') { throw new Error(); }
			    if (PARANOIA && typeof(b) !== 'string') { throw new Error(); }
			    return ( (a === b) ? 0 : ( (a > b) ? 1 : -1 ) );
			};

			const isNumericalExpr = /^(0|[1-9]\d*)$/;
			const sortKeys = obj => {
			    if (Array.isArray(obj)) {
			        return obj.map(sortKeys);
			    }
			    if (obj instanceof Object) {
			        let numeric = [];
			        let nonNumeric = [];
			        Object.keys(obj).forEach(key => {
			            if (isNumericalExpr.test(key)) {
			                numeric.push(+key);
			            } else {
			                nonNumeric.push(key);
			            }
			        });
			        return numeric.sort((a, b) => a - b).concat(nonNumeric.sort()).reduce((result, key) => {
			            result[key] = sortKeys(obj[key]);
			            return result;
			        }, {});
			    }
			    return obj;
			};
			// Should have the same behaviour as
			// https://www.npmjs.com/package/json.sortify when called with one argument
			module.exports.sortify = (obj) => {
			    return JSON.stringify(sortKeys(obj));
			};

			Object.freeze(module.exports);

			},
			"sha256.js": function(module, exports, require){
			/*@flow*/
			/*
			 * Copyright 2024 XWiki SAS
			 *
			 * This is free software; you can redistribute it and/or modify it
			 * under the terms of the GNU Lesser General Public License as
			 * published by the Free Software Foundation; either version 2.1 of
			 * the License, or (at your option) any later version.
			 *
			 * This software is distributed in the hope that it will be useful,
			 * but WITHOUT ANY WARRANTY; without even the implied warranty of
			 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
			 * Lesser General Public License for more details.
			 *
			 * You should have received a copy of the GNU Lesser General Public
			 * License along with this software; if not, write to the Free
			 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
			 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
			 */
			var asm_sha256 = require('./sha256/exports.js');
			var old = require('./SHA256.js');
			var Common = require('./Common');

			/*::
			export type Sha256_t = string;
			*/

			var brokenTextEncode = function (str) {
			    var out = new Uint8Array(str.length);
			    for (var i = 0; i < str.length; i++) {
			        out[i] = str.charCodeAt(i) & 0xff;
			    }
			    return out;
			};

			module.exports.check = function (hex /*:any*/) /*:Sha256_t*/ {
			    if (typeof(hex) !== 'string') { throw new Error(); }
			    if (!/[a-f0-9]{64}/.test(hex)) { throw new Error(); }
			    return hex;
			};

			module.exports.hex_sha256 = function (d /*:string*/) /*:Sha256_t*/ {
			    d = d+'';
			    var ret = asm_sha256.hex(brokenTextEncode(d));
			    if (Common.PARANOIA) {
			        var oldHash = old.hex_sha256(d);
			        if (oldHash !== ret) {
			            try {
			                throw new Error();
			            } catch (e) {
			                console.log({
			                    hashErr: e,
			                    badHash: d,
			                    asmHasher: asm_sha256.hex,
			                    oldHasher: old.hex_sha256
			                });
			            }
			            return oldHash;
			        }
			    }
			    return ret;
			};

			Object.freeze(module.exports);

			},
			"Message.js": function(module, exports, require){
			var Common = require('./Common');
			//var Operation = require('./Operation');
			var Patch = require('./Patch');
			var Sha = require('./sha256');

			var Message = module.exports;

			var PATCH        = Message.PATCH        = 2;
			var CHECKPOINT   = Message.CHECKPOINT   = 4;

			/*::
			import type { Sha256_t } from './sha256'
			import type { Patch_t } from './Patch'
			export type Message_Type_t = 2 | 4;
			export type Message_t = {
			    type: 'Message',
			    messageType: Message_Type_t,
			    content: Patch_t,
			    lastMsgHash: Sha256_t,
			    hashOf: Sha256_t,
			    mut: {
			        parentCount: ?number,
			        isInitialMessage: boolean,
			        parent: ?Message_t,

			        isFromMe: ?boolean,
			        time: ?number,
			        author: ?string,
			        serverHash: ?string,
			    }
			}
			*/

			var check = Message.check = function(msg /*:any*/) /*:Message_t*/ {
			    Common.assert(msg.type === 'Message');
			    Common.assert(msg.messageType === PATCH || msg.messageType === CHECKPOINT);
			    Patch.check(msg.content);
			    Common.assert(typeof(msg.lastMsgHash) === 'string');
			    return msg;
			};

			var DUMMY_HASH /*:Sha256_t*/ = "";

			var create = Message.create = function (
			    type /*:Message_Type_t*/,
			    content /*:Patch_t*/,
			    lastMsgHash /*:Sha256_t*/) /*:Message_t*/
			{
			    var msg = {
			        type: 'Message',
			        messageType: type,
			        content: content,
			        lastMsgHash: lastMsgHash,
			        hashOf: DUMMY_HASH,
			        mut: {
			            parentCount: undefined,
			            isInitialMessage: false,
			            isFromMe: false,
			            parent: undefined,
			            time: undefined,
			            author: undefined,
			            serverHash: undefined,
			        }
			    };
			    msg.hashOf = hashOf(msg);
			    if (Common.PARANOIA) { check(msg); }
			    return Object.freeze(msg);
			};

			// $FlowFixMe doesn't like the toString()
			var toString = Message.toStr = Message.toString = function (msg /*:Message_t*/) {
			    if (Common.PARANOIA) { check(msg); }
			    if (msg.messageType === PATCH || msg.messageType === CHECKPOINT) {
			        if (!msg.content) { throw new Error(); }
			        return JSON.stringify([msg.messageType, Patch.toObj(msg.content), msg.lastMsgHash]);
			    } else {
			        throw new Error();
			    }
			};

			Message.fromString = function (str /*:string*/) /*:Message_t*/ {
			    var obj = {};
			    if (typeof(str) === "object") {
			        obj = str;
			        str = str.msg;
			    }
			    var m = JSON.parse(str);
			    if (m[0] !== CHECKPOINT && m[0] !== PATCH) { throw new Error("invalid message type " + m[0]); }
			    var msg = create(m[0], Patch.fromObj(m[1], (m[0] === CHECKPOINT)), m[2]);
			    msg.mut.author = obj.author;
			    msg.mut.time = obj.time && new Date(obj.time);
			    msg.mut.serverHash = obj.serverHash;
			    return Object.freeze(msg);
			};

			var hashOf = Message.hashOf = function (msg /*:Message_t*/) {
			    if (Common.PARANOIA) { check(msg); }
			    var hash = Sha.hex_sha256(toString(msg));
			    return hash;
			};

			Object.freeze(module.exports);

			},
			"ChainPad.js": function(module, exports, require){
			var Common = module.exports.Common = require('./Common');
			var Operation = module.exports.Operation = require('./Operation');
			var Patch = module.exports.Patch = require('./Patch');
			var Message = module.exports.Message = require('./Message');
			var Sha = module.exports.Sha = require('./sha256');
			var Diff = module.exports.Diff = require('./Diff');

			var TextTransformer = module.exports.TextTransformer = require('./transform/TextTransformer');
			module.exports.NaiveJSONTransformer = require('./transform/NaiveJSONTransformer');
			module.exports.SmartJSONTransformer = require('./transform/SmartJSONTransformer');

			// hex_sha256('')
			var EMPTY_STR_HASH = module.exports.EMPTY_STR_HASH =
			    'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';
			var ZERO = '0000000000000000000000000000000000000000000000000000000000000000';

			// Default number of patches between checkpoints (patches older than this will be pruned)
			// default for realtime.config.checkpointInterval
			var DEFAULT_CHECKPOINT_INTERVAL = 50;

			// Default number of milliseconds to wait before syncing to the server
			var DEFAULT_AVERAGE_SYNC_MILLISECONDS = 300;

			// By default, we allow checkpoints at any place but if this is set true, we will blow up on chains
			// which have checkpoints not where we expect them to be.
			var DEFAULT_STRICT_CHECKPOINT_VALIDATION = false;

			var debug = function (realtime, msg) {
			    if (realtime.logLevel > 1) {
			        console.log("[" + realtime.userName + "]  " + msg);
			    }
			};

			var warn = function (realtime, msg) {
			    if (realtime.logLevel > 0) {
			        console.error("[" + realtime.userName + "]  " + msg);
			    }
			};

			var schedule = function (realtime, func, timeout) {
			    if (realtime.aborted) { return; }
			    if (!timeout) {
			        timeout = Math.floor(Math.random() * 2 * realtime.config.avgSyncMilliseconds);
			    }
			    var to = setTimeout(function () {
			        realtime.schedules.splice(realtime.schedules.indexOf(to), 1);
			        func();
			    }, timeout);
			    realtime.schedules.push(to);
			    return to;
			};

			var unschedule = function (realtime, schedule) {
			    var index = realtime.schedules.indexOf(schedule);
			    if (index > -1) {
			        realtime.schedules.splice(index, 1);
			    }
			    clearTimeout(schedule);
			};

			var onMessage = function (realtime, message, callback /*:(?string)=>void*/) {
			    if (!realtime.messageHandlers.length) {
			        callback("no onMessage() handler registered");
			    }
			    try {
			        realtime.messageHandlers.forEach(function (handler) {
			            handler(message, function () {
			                callback.apply(null, arguments);
			                callback = function () { };
			            });
			        });
			    } catch (e) {
			        callback(e.stack);
			    }
			};

			var sendMessage = function (realtime, msg, callback, timeSent) {
			    var strMsg = Message.toStr(msg);

			    onMessage(realtime, strMsg, function (err) {
			        if (err) {
			            debug(realtime, "Posting to server failed [" + err + "]");
			            realtime.pending = null;
			            realtime.syncSchedule = schedule(realtime, function () { sync(realtime); });
			        } else {
			            var pending = realtime.pending;
			            realtime.pending = null;
			            if (!pending) { throw new Error(); }
			            Common.assert(pending.hash === msg.hashOf);
			            if (handleMessage(realtime, strMsg, true)) {
			                realtime.timeOfLastSuccess = +new Date();
			                realtime.lag = +new Date() - pending.timeSent;
			            } else {
			                debug(realtime, "Our message [" + msg.hashOf + "] failed validation");
			            }
			            pending.callback();
			        }
			    });

			    /*
			    var timeout = schedule(realtime, function () {
			        debug(realtime, "Failed to send message [" + msg.hashOf + "] to server");
			        var pending = realtime.pending;
			        if (pending) {
			            //var timeSent = pending.timeSent;
			            realtime.pending = null;
			            realtime.syncSchedule = -1;
			        }
			        sync(realtime, 0);
			        if (!pending) {
			            throw new Error("INTERNAL ERROR: Message timed out but no realtime.pending");
			        }
			    }, 10000 + (Math.random() * 5000));
			    */

			    if (realtime.pending) { throw new Error("there is already a pending message"); }
			    if (realtime.timeOfLastSuccess === -1) { realtime.timeOfLastSuccess = +new Date(); }
			    realtime.pending = {
			        hash: msg.hashOf,
			        timeSent: +new Date(),
			        callback: function () {
			            //unschedule(realtime, timeout);
			            realtime.syncSchedule = schedule(realtime, function () { sync(realtime); }, 0);
			            callback();
			        }
			    };
			    if (Common.PARANOIA) { check(realtime); }
			};

			var settle = function (realtime) {
			    var onSettle = realtime.onSettle;
			    realtime.onSettle = [];
			    onSettle.forEach(function (handler) {
			        try {
			            handler();
			        } catch (e) {
			            warn(realtime, "Error in onSettle handler [" + e.stack + "]");
			        }
			    });
			};

			var inversePatch = function (patch) {
			    if (!patch.mut.inverseOf) { throw new Error(); }
			    return patch.mut.inverseOf;
			};

			var sync = function (realtime, timeSent) {
			    if (Common.PARANOIA) { check(realtime); }
			    if (realtime.syncSchedule && !realtime.pending) {
			        unschedule(realtime, realtime.syncSchedule);
			        realtime.syncSchedule = null;
			    } else {
			        //debug(realtime, "already syncing...");
			        // we're currently waiting on something from the server.
			        return;
			    }

			    realtime.uncommitted = Patch.simplify(
			        realtime.uncommitted, realtime.authDoc, realtime.config.operationSimplify);

			    if (realtime.uncommitted.operations.length === 0) {
			        //debug(realtime, "No data to sync to the server, sleeping");
			        settle(realtime);
			        realtime.timeOfLastSuccess = +new Date();
			        realtime.syncSchedule = schedule(realtime, function () { sync(realtime); });
			        return;
			    }

			    var pc = parentCount(realtime, realtime.best) + 1;
			    if ((pc % realtime.config.checkpointInterval) === 0) {
			        var best = realtime.best;
			        debug(realtime, "Sending checkpoint (interval [" + realtime.config.checkpointInterval +
			            "]) patch no [" + pc + "]");
			        debug(realtime, parentCount(realtime, realtime.best));
			        if (!best || !best.content || !inversePatch(best.content)) { throw new Error(); }
			        var cpp = Patch.createCheckpoint(realtime.authDoc,
			                                         realtime.authDoc,
			                                         inversePatch(best.content).parentHash);
			        var cp = Message.create(Message.CHECKPOINT, cpp, best.hashOf);
			        sendMessage(realtime, cp, function () {
			            debug(realtime, "Checkpoint sent and accepted");
			        });
			        return;
			    }

			    var msg;
			    if (realtime.setContentPatch) {
			        msg = realtime.setContentPatch;
			    } else {
			        msg = Message.create(Message.PATCH, realtime.uncommitted, realtime.best.hashOf);
			    }

			    sendMessage(realtime, msg, function () {
			        //debug(realtime, "patch sent");
			        if (realtime.setContentPatch) {
			            debug(realtime, "initial Ack received [" + msg.hashOf + "]");
			            realtime.setContentPatch = null;
			        }
			    });
			};

			var storeMessage = function (realtime, msg) {
			    Common.assert(msg.lastMsgHash);
			    Common.assert(msg.hashOf);
			    realtime.messages[msg.hashOf] = msg;
			    (realtime.messagesByParent[msg.lastMsgHash] =
			        realtime.messagesByParent[msg.lastMsgHash] || []).push(msg);
			};

			var forgetMessage = function (realtime, msg) {
			    Common.assert(msg.lastMsgHash);
			    Common.assert(msg.hashOf);
			    delete realtime.messages[msg.hashOf];
			    var list = realtime.messagesByParent[msg.lastMsgHash];
			    Common.assert(list.indexOf(msg) > -1);
			    list.splice(list.indexOf(msg), 1);
			    if (list.length === 0) {
			        delete realtime.messagesByParent[msg.lastMsgHash];
			    }
			    var children = realtime.messagesByParent[msg.hashOf];
			    if (children) {
			        for (var i = 0; i < children.length; i++) {
			            delete children[i].mut.parent;
			        }
			    }
			};

			var create = function (config) {

			    var zeroPatch = Patch.create(EMPTY_STR_HASH);
			    mkInverse(zeroPatch, '');
			    var zeroMsg = Message.create(Message.PATCH, zeroPatch, ZERO);
			    zeroMsg.mut.parentCount = 0;
			    zeroMsg.mut.isInitialMessage = true;
			    var best = zeroMsg;

			    var initMsg;
			    if (config.initialState !== '') {
			        var initPatch = Patch.create(EMPTY_STR_HASH);
			        Patch.addOperation(initPatch, Operation.create(0, 0, config.initialState));
			        mkInverse(initPatch, '');
			        initMsg = Message.create(Message.PATCH, initPatch, zeroMsg.hashOf);
			        initMsg.mut.isInitialMessage = true;
			        best = initMsg;
			    }

			    var realtime = {
			        type: 'ChainPad',

			        authDoc: config.initialState,

			        config: config,

			        logLevel: config.logLevel,

			        /** A patch representing all uncommitted work. */
			        uncommitted: Patch.create(inversePatch(best.content).parentHash),

			        patchHandlers: [],
			        changeHandlers: [],

			        messageHandlers: [],

			        schedules: [],
			        aborted: false,

			        syncSchedule: -2,

			        // this is only used if PARANOIA is enabled.
			        userInterfaceContent: config.initialState,

			        // If we want to set the content to a particular thing, this patch will be sent across the
			        // wire. If the patch is not accepted we will not try to recover it. This is used for
			        // setting initial state.
			        setContentPatch: initMsg,

			        // hash and callback for previously send patch, currently in flight.
			        pending: undefined,

			        messages: {},
			        messagesByParent: {},

			        rootMessage: zeroMsg,

			        onSettle: [],

			        userName: config.userName,

			        best: best,

			        lag: 0,
			        timeOfLastSuccess: -1,
			    };
			    storeMessage(realtime, zeroMsg);
			    if (initMsg) {
			        storeMessage(realtime, initMsg);
			    }
			    return realtime;
			};

			var getParent = function (realtime, message) {
			    var parent = message.mut.parent = message.mut.parent || realtime.messages[message.lastMsgHash];
			    return parent;
			};

			var check = function(realtime) {
			    Common.assert(realtime.type === 'ChainPad');
			    Common.assert(typeof(realtime.authDoc) === 'string');

			    Patch.check(realtime.uncommitted, realtime.authDoc.length);

			    var uiDoc = Patch.apply(realtime.uncommitted, realtime.authDoc);
			    Common.assert(uiDoc.length === uncommittedDocLength(realtime));
			    if (realtime.userInterfaceContent !== '') {
			        Common.assert(uiDoc === realtime.userInterfaceContent);
			    }

			    if (!Common.VALIDATE_ENTIRE_CHAIN_EACH_MSG) { return; }

			    var doc = realtime.authDoc;
			    var patchMsg = realtime.best;
			    Common.assert(inversePatch(patchMsg.content).parentHash === realtime.uncommitted.parentHash);
			    var patches = [];
			    do {
			        patches.push(patchMsg);
			        doc = Patch.apply(inversePatch(patchMsg.content), doc);
			    } while ((patchMsg = getParent(realtime, patchMsg)));
			    if (realtime.rootMessage.content.isCheckpoint) {
			        if (doc !== realtime.rootMessage.content.operations[0].toInsert) { throw new Error(); }
			    } else if (doc !== '') { throw new Error(); }
			    while ((patchMsg = patches.pop())) {
			        doc = Patch.apply(patchMsg.content, doc);
			    }
			    Common.assert(doc === realtime.authDoc);
			};

			var uncommittedDocLength = function (realtime) {
			    return realtime.authDoc.length + Patch.lengthChange(realtime.uncommitted);
			};

			var doOperation = function (realtime, op) {
			    if (Common.PARANOIA) {
			        check(realtime);
			        realtime.userInterfaceContent = Operation.apply(op, realtime.userInterfaceContent);
			    }
			    Operation.check(op, uncommittedDocLength(realtime));
			    Patch.addOperation(realtime.uncommitted, op);
			};

			var doPatch = function (realtime, patch) {
			    if (Common.PARANOIA) {
			        check(realtime);
			        Common.assert(Patch.invert(realtime.uncommitted, realtime.authDoc).parentHash ===
			            patch.parentHash);
			        realtime.userInterfaceContent = Patch.apply(patch, realtime.userInterfaceContent);
			    }
			    Patch.check(patch, uncommittedDocLength(realtime));
			    realtime.uncommitted = Patch.merge(realtime.uncommitted, patch);
			};

			var isAncestorOf = function (realtime, ancestor, decendent) {
			    if (!ancestor) { return false; }
			    for (;;) {
			        if (!decendent) { return false; }
			        if (ancestor === decendent) { return true; }
			        decendent = getParent(realtime, decendent);
			    }
			};

			var parentCount = function (realtime, message) {
			    if (typeof(message.mut.parentCount) === 'number') { return message.mut.parentCount; }
			    var msgs = [];
			    for (; (typeof(message.mut.parentCount) !== 'number'); message = getParent(realtime, message)) {
			        if (!message) {
			            if (message === realtime.rootMessage) {
			                throw new Error("root message does not have parent count");
			            }
			            throw new Error("parentCount called on unlinked message");
			        }
			        msgs.unshift(message);
			    }
			    var pc = message.mut.parentCount;
			    for (var i = 0; i < msgs.length; i++) {
			        msgs[i].mut.parentCount = ++pc;
			    }
			    return pc;
			};

			var applyPatch = function (realtime, isFromMe, patch) {
			    Common.assert(patch);
			    var newAuthDoc;
			    if (isFromMe) {
			        // Case 1: We're applying a patch which we originally created (yay our work was accepted)
			        //         We will merge the inverse of the patch with our uncommitted work in order that
			        //         we do not try to commit that work over again.
			        // Case 2: We're reverting a patch which had originally come from us, a.k.a. we're applying
			        //         the inverse of that patch.
			        //
			        // In either scenario, we want to apply the inverse of the patch we are applying, to the
			        // uncommitted work. Whatever we "add" to the authDoc we "remove" from the uncommittedWork.
			        //
			        Common.assert(patch.parentHash === realtime.uncommitted.parentHash);
			        realtime.uncommitted = Patch.merge(inversePatch(patch), realtime.uncommitted);

			    } else {
			        // It's someone else's patch which was received, we need to *transform* out uncommitted
			        // work over their patch in order to preserve intent as much as possible.
			        //debug(realtime, "Transforming patch " + JSON.stringify(realtime.uncommitted.operations));
			        realtime.uncommitted = Patch.transform(
			            realtime.uncommitted,
			            patch,
			            realtime.authDoc,
			            realtime.config.patchTransformer
			        );
			        //debug(realtime, "By " + JSON.stringify(patch.operations) +
			          //  "\nResult " + JSON.stringify(realtime.uncommitted.operations));
			        if (realtime.config.validateContent) {
			            newAuthDoc = Patch.apply(patch, realtime.authDoc);
			            var userDoc = Patch.apply(realtime.uncommitted, newAuthDoc);
			            if (!realtime.config.validateContent(userDoc)) {
			                warn(realtime, "Transformed patch is not valid");
			                // big hammer
			                realtime.uncommitted = Patch.create(Sha.hex_sha256(realtime.authDoc));
			            }
			        }
			    }
			    Common.assert(realtime.uncommitted.parentHash === inversePatch(patch).parentHash);

			    realtime.authDoc = newAuthDoc || Patch.apply(patch, realtime.authDoc);

			    if (Common.PARANOIA) {
			        Common.assert(realtime.uncommitted.parentHash === inversePatch(patch).parentHash);
			        Common.assert(Sha.hex_sha256(realtime.authDoc) === realtime.uncommitted.parentHash);
			        realtime.userInterfaceContent = Patch.apply(realtime.uncommitted, realtime.authDoc);
			    }
			};

			var revertPatch = function (realtime, isFromMe, patch) {
			    applyPatch(realtime, isFromMe, inversePatch(patch));
			};

			var getBestChild = function (realtime, msg) {
			    var best = msg;
			    (realtime.messagesByParent[msg.hashOf] || []).forEach(function (child) {
			        Common.assert(child.lastMsgHash === msg.hashOf);
			        child = getBestChild(realtime, child);
			        if (parentCount(realtime, child) > parentCount(realtime, best)) { best = child; }
			    });
			    return best;
			};

			var pushUIPatch = function (realtime, patch) {
			    if (!patch.operations.length) { return; }
			    // push the uncommittedPatch out to the user interface.
			    realtime.patchHandlers.forEach(function (handler) { handler(patch); });
			    realtime.changeHandlers.forEach(function (handler) {
			        patch.operations.forEach(function (op) {
			            handler(op.offset, op.toRemove, op.toInsert);
			        });
			    });
			};

			var validContent = function (realtime, contentGetter) {
			    try {
			        return realtime.config.validateContent(contentGetter());
			    } catch (e) {
			        warn(realtime, "Error in content validator [" + e.stack + "]");
			    }
			    return false;
			};

			var forEachParent = function (realtime, patch, callback) {
			    for (var m = getParent(realtime, patch); m; m = getParent(realtime, m)) {
			        if (callback(m) === false) { return; }
			    }
			};

			var mkInverse = function (patch, content) {
			    if (patch.mut.inverseOf) { return; }
			    var inverse = patch.mut.inverseOf = Patch.invert(patch, content);
			    inverse.mut.inverseOf = patch;
			};

			var handleMessage = function (realtime, msgStr, isFromMe) {

			    if (Common.PARANOIA) { check(realtime); }
			    var msg = Message.fromString(msgStr);

			    debug(realtime, JSON.stringify([msg.hashOf, msg.content.operations]));

			    if (realtime.messages[msg.hashOf]) {
			        if (realtime.setContentPatch && realtime.setContentPatch.hashOf === msg.hashOf) {
			            // We got the initial state patch, channel already has a pad, no need to send it.
			            realtime.setContentPatch = null;
			        } else {
			            if (msg.content.isCheckpoint) {
			                debug(realtime, "[" +
			                    (isFromMe ? "our" : "their") +
			                        "] Checkpoint [" + msg.hashOf + "] is already known");
			                return true;
			            }
			            debug(realtime, "Patch [" + msg.hashOf + "] is already known");
			        }
			        if (Common.PARANOIA) { check(realtime); }
			        return;
			    }

			    if (msg.content.isCheckpoint &&
			        !validContent(realtime, function () { return msg.content.operations[0].toInsert; }))
			    {
			        // If it's not a checkpoint, we verify it later on...
			        debug(realtime, "Checkpoint [" + msg.hashOf + "] failed content validation");
			        return;
			    }

			    storeMessage(realtime, msg);

			    if (!isAncestorOf(realtime, realtime.rootMessage, msg)) {
			        if (msg.content.isCheckpoint && realtime.best.mut.isInitialMessage) {
			            // We're starting with a trucated chain from a checkpoint, we will adopt this
			            // as the root message and go with it...
			            debug(realtime, 'applying checkpoint [' + msg.hashOf + ']');
			            var userDoc = Patch.apply(realtime.uncommitted, realtime.authDoc);
			            Common.assert(!Common.PARANOIA || realtime.userInterfaceContent === userDoc);
			            var fixUserDocPatch = Patch.invert(realtime.uncommitted, realtime.authDoc);
			            Patch.addOperation(fixUserDocPatch,
			                Operation.create(0, realtime.authDoc.length, msg.content.operations[0].toInsert));
			            fixUserDocPatch =
			                Patch.simplify(fixUserDocPatch, userDoc, realtime.config.operationSimplify);

			            msg.mut.parentCount = 0;
			            realtime.rootMessage = realtime.best = msg;

			            realtime.authDoc = msg.content.operations[0].toInsert;
			            realtime.uncommitted = Patch.create(Sha.hex_sha256(realtime.authDoc));
			            pushUIPatch(realtime, fixUserDocPatch);

			            if (Common.PARANOIA) { realtime.userInterfaceContent = realtime.authDoc; }
			            return true;
			        } else {
			            // we'll probably find the missing parent later.
			            debug(realtime, "Patch [" + msg.hashOf + "] not connected to root (parent: [" +
			                msg.lastMsgHash + "])");
			            if (Common.PARANOIA) { check(realtime); }
			            return;
			        }
			    }

			    // of this message fills in a hole in the chain which makes another patch better, swap to the
			    // best child of this patch since longest chain always wins.
			    msg = getBestChild(realtime, msg);
			    msg.mut.isFromMe = isFromMe;
			    var patch = msg.content;

			    // Find the ancestor of this patch which is in the main chain, reverting as necessary
			    var toRevert = [];
			    var commonAncestor = realtime.best;
			    if (!isAncestorOf(realtime, realtime.best, msg)) {
			        var pcBest = parentCount(realtime, realtime.best);
			        var pcMsg = parentCount(realtime, msg);
			        if (pcBest < pcMsg
			          || (pcBest === pcMsg
			            && Common.strcmp(realtime.best.hashOf, msg.hashOf) > 0))
			        {
			            // switch chains
			            while (commonAncestor && !isAncestorOf(realtime, commonAncestor, msg)) {
			                toRevert.push(commonAncestor);
			                commonAncestor = getParent(realtime, commonAncestor);
			            }
			            Common.assert(commonAncestor);
			            debug(realtime, "Patch [" + msg.hashOf + "] better than best chain, switching");
			        } else {
			            debug(realtime, "Patch [" + msg.hashOf + "] chain is [" + pcMsg + "] best chain is [" +
			                pcBest + "]");
			            if (Common.PARANOIA) { check(realtime); }
			            return true;
			        }
			    }

			    // Find the parents of this patch which are not in the main chain.
			    var toApply = [];
			    var current = msg;
			    do {
			        toApply.unshift(current);
			        current = getParent(realtime, current);
			        Common.assert(current);
			    } while (current !== commonAncestor);


			    var authDocAtTimeOfPatch = realtime.authDoc;

			    toRevert.forEach(function (tr) {
			        authDocAtTimeOfPatch = Patch.apply(inversePatch(tr.content), authDocAtTimeOfPatch);
			    });

			    toApply.forEach(function (ta, i) {
			        // toApply.length-1 because we do not want to apply the new patch.
			        if (i === toApply.length - 1) { return; }
			        mkInverse(ta.content, authDocAtTimeOfPatch);
			        authDocAtTimeOfPatch = Patch.apply(ta.content, authDocAtTimeOfPatch);
			    });

			    var headAtTimeOfPatch = realtime.best;
			    if (toApply.length > 1) {
			        headAtTimeOfPatch = toApply[toApply.length-2];
			        Common.assert(headAtTimeOfPatch);
			    } else if (toRevert.length) {
			        headAtTimeOfPatch = getParent(realtime, toRevert[toRevert.length-1]);
			        Common.assert(headAtTimeOfPatch);
			    }
			    Common.assert(inversePatch(headAtTimeOfPatch.content).parentHash);
			    Common.assert(!Common.PARANOIA ||
			        inversePatch(headAtTimeOfPatch.content).parentHash ===
			            Sha.hex_sha256(authDocAtTimeOfPatch));

			    if (inversePatch(headAtTimeOfPatch.content).parentHash !== patch.parentHash) {
			        debug(realtime, "patch [" + msg.hashOf + "] parentHash is not valid");
			        if (Common.PARANOIA) { check(realtime); }
			        if (Common.TESTING) { throw new Error(); }
			        forgetMessage(realtime, msg);
			        return;
			    }

			    if (patch.isCheckpoint && realtime.config.noPrune) ; else if (patch.isCheckpoint) {
			        // Ok, we have a checkpoint patch.
			        // If the chain length is not equal to checkpointInterval then this patch is invalid.
			        var checkpointP;
			        forEachParent(realtime, msg, function (m) {
			            if (m.content.isCheckpoint) {
			                if (checkpointP) {
			                    checkpointP = m;
			                    return false;
			                }
			                checkpointP = m;
			            }
			        });
			        if (checkpointP && checkpointP !== realtime.rootMessage) {
			            var point = parentCount(realtime, checkpointP);
			            if (realtime.config.strictCheckpointValidation &&
			                (point % realtime.config.checkpointInterval) !== 0)
			            {
			                debug(realtime, "checkpoint [" + msg.hashOf + "] at invalid point [" + point + "]");
			                if (Common.PARANOIA) { check(realtime); }
			                if (Common.TESTING) { throw new Error(); }
			                forgetMessage(realtime, msg);
			                return;
			            }

			            // Time to prune some old messages from the chain
			            debug(realtime, "checkpoint [" + msg.hashOf + "]");
			            forEachParent(realtime, checkpointP, function (m) {
			                debug(realtime, "pruning [" + m.hashOf + "]");
			                forgetMessage(realtime, m);
			            });
			            realtime.rootMessage = checkpointP;
			        }
			    } else {
			        var simplePatch =
			            Patch.simplify(patch, authDocAtTimeOfPatch, realtime.config.operationSimplify);
			        if (!Patch.equals(simplePatch, patch)) {
			            debug(realtime, "patch [" + msg.hashOf + "] can be simplified");
			            if (Common.PARANOIA) { check(realtime); }
			            if (Common.TESTING) { throw new Error(); }
			            forgetMessage(realtime, msg);
			            return;
			        }

			        if (!validContent(realtime,
			            function () { return Patch.apply(patch, authDocAtTimeOfPatch); }))
			        {
			            debug(realtime, "Patch [" + msg.hashOf + "] failed content validation");
			            return;
			        }
			    }

			    mkInverse(patch, authDocAtTimeOfPatch);

			    realtime.uncommitted = Patch.simplify(
			        realtime.uncommitted, realtime.authDoc, realtime.config.operationSimplify);
			    var oldUserInterfaceContent = Patch.apply(realtime.uncommitted, realtime.authDoc);
			    if (Common.PARANOIA) {
			        Common.assert(oldUserInterfaceContent === realtime.userInterfaceContent);
			    }

			    // Derive the patch for the user's uncommitted work
			    var uncommittedPatch = Patch.invert(realtime.uncommitted, realtime.authDoc);

			    toRevert.forEach(function (tr) {
			        debug(realtime, "reverting [" + tr.hashOf + "]");
			        if (tr.mut.isFromMe) {
			            debug(realtime, "reverting patch 'from me' [" + JSON.stringify(tr.content.operations) + "]");
			        }
			        uncommittedPatch = Patch.merge(uncommittedPatch, inversePatch(tr.content));
			        revertPatch(realtime, tr.mut.isFromMe, tr.content);
			    });

			    toApply.forEach(function (ta) {
			        debug(realtime, "applying [" + ta.hashOf + "]");
			        uncommittedPatch = Patch.merge(uncommittedPatch, ta.content);
			        applyPatch(realtime, ta.mut.isFromMe, ta.content);
			    });

			    uncommittedPatch = Patch.merge(uncommittedPatch, realtime.uncommitted);
			    uncommittedPatch = Patch.simplify(
			        uncommittedPatch, oldUserInterfaceContent, realtime.config.operationSimplify);

			    realtime.best = msg;

			    if (Common.PARANOIA) {
			        // apply the uncommittedPatch to the userInterface content.
			        var newUserInterfaceContent = Patch.apply(uncommittedPatch, oldUserInterfaceContent);
			        Common.assert(realtime.userInterfaceContent.length === uncommittedDocLength(realtime));
			        Common.assert(newUserInterfaceContent === realtime.userInterfaceContent);
			    }

			    pushUIPatch(realtime, uncommittedPatch);

			    if (!realtime.uncommitted.operations.length) {
			        settle(realtime);
			    }

			    if (Common.PARANOIA) { check(realtime); }

			    return true;
			};

			var getDepthOfState = function (content, minDepth, realtime) {
			    Common.assert(typeof(content) === 'string');

			    // minimum depth is an optional argument which defaults to zero
			    minDepth = minDepth || 0;

			    if (minDepth === 0 && realtime.authDoc === content) {
			        return 0;
			    }

			    var hash = Sha.hex_sha256(content);

			    var patchMsg = realtime.best;
			    var depth = 0;

			    do {
			        if (depth < minDepth) ; else {
			            //console.log("Exceeded minimum depth");
			            // you *have* exceeded the minimum depth
			            if (patchMsg.content.parentHash === hash) {
			                // you found it!
			                return depth + 1;
			            }
			        }
			        depth++;
			    } while ((patchMsg = getParent(realtime, patchMsg)));
			    return -1;
			};

			var getContentAtState = function (realtime, msg) {
			    var patches = [ msg ];
			    while (patches[0] !== realtime.rootMessage) {
			        var parent = getParent(realtime, patches[0]);
			        if (!parent) {
			            return { error: 'not connected to root', doc: undefined };
			        }
			        patches.unshift(parent);
			    }
			    var doc = '';
			    if (realtime.rootMessage.content.operations.length) {
			        Common.assert(realtime.rootMessage.content.operations.length === 1);
			        doc = realtime.rootMessage.content.operations[0].toInsert;
			    }
			    for (var i = 1; i < patches.length; i++) {
			        doc = Patch.apply(patches[i].content, doc);
			    }
			    return { error: undefined, doc: doc };
			};

			/*::
			export type ChainPad_BlockContent_t = {
			    error: ?string,
			    doc: ?string
			};
			export type ChainPad_Block_t = {
			    type: 'Block',
			    hashOf: string,
			    lastMsgHash: string,
			    isCheckpoint: boolean,
			    getParent: ()=>?ChainPad_Block_t,
			    getContent: ()=>{
			        error: ?string,
			        doc: ?string
			    },
			    getPatch: ()=>Patch_t,
			    getInversePatch: ()=>Patch_t,
			    equals: (?ChainPad_Block_t, ?any)=>boolean
			};
			*/

			var wrapMessage = function (realtime, msg) /*:ChainPad_Block_t*/ {
			    return Object.freeze({
			        type: 'Block',
			        hashOf: msg.hashOf,
			        lastMsgHash: msg.lastMsgHash,
			        isCheckpoint: !!msg.content.isCheckpoint,
			        isFromMe: msg.mut && msg.mut.isFromMe,
			        author: msg.mut && msg.mut.author,
			        serverHash: msg.mut && msg.mut.serverHash,
			        time: msg.mut && msg.mut.time,
			        getParent: function () {
			            var parentMsg = getParent(realtime, msg);
			            if (parentMsg) { return wrapMessage(realtime, parentMsg); }
			        },
			        getContent: function () { return getContentAtState(realtime, msg); },
			        getPatch: function () { return Patch.clone(msg.content); },
			        getInversePatch: function () { return Patch.clone(inversePatch(msg.content)); },
			        equals: function (block, msgOpt) {
			            if (msgOpt) { return msg === msgOpt; }
			            if (!block || typeof(block) !== 'object' || block.type !== 'Block') { return false; }
			            return block.equals(block, msg);
			        }
			    });
			};

			var mkConfig = function (config) {
			    config = config || {};
			    if (config.transformFunction) {
			        throw new Error("chainpad config transformFunction is nolonger used");
			    }
			    return Object.freeze({
			        initialState: config.initialState || '',
			        checkpointInterval: config.checkpointInterval || DEFAULT_CHECKPOINT_INTERVAL,
			        avgSyncMilliseconds: config.avgSyncMilliseconds || DEFAULT_AVERAGE_SYNC_MILLISECONDS,
			        strictCheckpointValidation: config.strictCheckpointValidation ||
			            DEFAULT_STRICT_CHECKPOINT_VALIDATION,
			        operationSimplify: config.operationSimplify || Operation.simplify,
			        logLevel: (typeof(config.logLevel) === 'number') ? config.logLevel : 2,
			        noPrune: config.noPrune,
			        patchTransformer: config.patchTransformer || TextTransformer,
			        userName: config.userName || 'anonymous',
			        validateContent: config.validateContent || function (x) { return true; },
			        diffFunction: config.diffFunction ||
			            function (strA, strB /*:string*/) {
			                return Diff.diff(strA, strB /*, config.diffBlockSize */);
			            },
			    });
			};

			/*::
			import type { Operation_Transform_t } from './Operation';
			import type { Operation_Simplify_t } from './Operation';
			import type { Operation_t } from './Operation';
			import type { Patch_t } from './Patch';
			import type { Patch_Transform_t } from './Patch';
			export type ChainPad_Config_t = {
			    initialState?: string,
			    checkpointInterval?: number,
			    avgSyncMilliseconds?: number,
			    validateContent?: (string)=>boolean,
			    strictCheckpointValidation?: boolean,
			    patchTransformer?: Patch_Transform_t,
			    operationSimplify?: Operation_Simplify_t,
			    logLevel?: number,
			    userName?: string,
			    noPrune?: boolean,
			    diffFunction?: (string, string)=>Array<Operation_t>,
			    diffBlockSize?: number
			};
			*/
			module.exports.create = function (conf /*:ChainPad_Config_t*/) {
			    var realtime = create(mkConfig(conf));
			    var out = {
			        onPatch: function (handler /*:(Patch_t)=>void*/) {
			            Common.assert(typeof(handler) === 'function');
			            realtime.patchHandlers.push(handler);
			        },
			        patch: function (patch /*:Patch_t|number*/, x /*:?number*/, y /*:?string*/) {
			            if (typeof(patch) === 'number') {
			                // Actually they meant to call realtime.change()
			                if (typeof(x) !== 'number' || typeof(y) !== 'string') { throw new Error(); }
			                out.change(patch, x, y);
			                return;
			            }
			            doPatch(realtime, patch);
			        },

			        onChange: function (handler /*:(number, number, string)=>void*/) {
			            Common.assert(typeof(handler) === 'function');
			            realtime.changeHandlers.push(handler);
			        },

			        change: function (offset /*:number*/, count /*:number*/, chars /*:string*/) {
			            if (count === 0 && chars === '') { return; }
			            doOperation(realtime, Operation.create(offset, count, chars));
			        },

			        contentUpdate: function (newContent /*:string*/) {
			            var ops = realtime.config.diffFunction(realtime.authDoc, newContent);
			            var uncommitted = Patch.create(realtime.uncommitted.parentHash);
			            Array.prototype.push.apply(uncommitted.operations, ops);
			            realtime.uncommitted = uncommitted;
			        },

			        onMessage: function (handler /*:(string, ()=>void)=>void*/) {
			            Common.assert(typeof(handler) === 'function');
			            realtime.messageHandlers.push(handler);
			        },

			        message: function (message /*:string*/) {
			            handleMessage(realtime, message, false);
			        },

			        start: function () {
			            realtime.aborted = false;
			            if (realtime.syncSchedule) { unschedule(realtime, realtime.syncSchedule); }
			            realtime.pending = null;
			            realtime.syncSchedule = schedule(realtime, function () { sync(realtime); });
			        },

			        abort: function () {
			            realtime.aborted = true;
			            realtime.schedules.forEach(function (s) { clearTimeout(s); });
			        },

			        sync: function () {
			            sync(realtime);
			        },

			        getAuthDoc: function () { return realtime.authDoc; },

			        getUserDoc: function () { return Patch.apply(realtime.uncommitted, realtime.authDoc); },

			        getDepthOfState: function (content /*:string*/, minDepth /*:?number*/) {
			            return getDepthOfState(content, minDepth, realtime);
			        },

			        onSettle: function (handler /*:()=>void*/) {
			            Common.assert(typeof(handler) === 'function');
			            realtime.onSettle.push(handler);
			        },

			        getAuthBlock: function () {
			            return wrapMessage(realtime, realtime.best);
			        },

			        getBlockForHash: function (hash /*:string*/) {
			            Common.assert(typeof(hash) === 'string');
			            var msg = realtime.messages[hash];
			            if (msg) { return wrapMessage(realtime, msg); }
			        },

			        getLag: function () {
			            var isPending = !!realtime.pending;
			            var lag = realtime.lag;
			            if (realtime.pending) { lag = +new Date() - realtime.timeOfLastSuccess; }
			            return {
			                pending: isPending,
			                lag: lag,
			                active: (!realtime.aborted && realtime.syncSchedule !== -2)
			            };
			        },

			        _: undefined
			    };
			    out._ = realtime;
			    return Object.freeze(out);
			};

			Object.freeze(module.exports);

			},
			"Operation.js": function(module, exports, require){
			var Common = require('./Common');

			var Operation = module.exports;

			/*::
			export type Operation_t = {
			    type: 'Operation',
			    offset: number,
			    toRemove: number,
			    toInsert: string
			};
			export type Operation_Packed_t = [number, number, string];
			export type Operation_Simplify_t = (Operation_t, string, typeof(Operation.simplify))=>?Operation_t;
			export type Operation_Transform_t = (string, Operation_t, Operation_t)=>?Operation_t;
			*/

			var check = Operation.check = function (op /*:any*/, docLength_opt /*:?number*/) /*:Operation_t*/ {
			    Common.assert(op.type === 'Operation');
			    if (!Common.isUint(op.offset)) { throw new Error(); }
			    if (!Common.isUint(op.toRemove)) { throw new Error(); }
			    if (typeof(op.toInsert) !== 'string') { throw new Error(); }
			    if (op.toRemove < 1 && op.toInsert.length < 1) { throw new Error(); }
			    Common.assert(typeof(docLength_opt) !== 'number' || op.offset + op.toRemove <= docLength_opt);
			    return op;
			};

			var create = Operation.create = function (
			    offset /*:?number*/,
			    toRemove /*:?number*/,
			    toInsert /*:?string*/)
			{
			    var out = {
			        type: 'Operation',
			        offset: offset || 0,
			        toRemove: toRemove || 0,
			        toInsert: toInsert || '',
			    };
			    if (Common.PARANOIA) { check(out); }
			    return Object.freeze(out);
			};

			Operation.toObj = function (op /*:Operation_t*/) {
			    if (Common.PARANOIA) { check(op); }
			    return [op.offset,op.toRemove,op.toInsert];
			};

			 // Allow any as input because we assert its type internally..
			Operation.fromObj = function (obj /*:any*/) {
			    Common.assert(Array.isArray(obj) && obj.length === 3);
			    return create(obj[0], obj[1], obj[2]);
			};

			/**
			 * @param op the operation to apply.
			 * @param doc the content to apply the operation on
			 */
			var apply = Operation.apply = function (op /*:Operation_t*/, doc /*:string*/)
			{
			    if (Common.PARANOIA) {
			        Common.assert(typeof(doc) === 'string');
			        check(op, doc.length);
			    }
			    return doc.substring(0,op.offset) + op.toInsert + doc.substring(op.offset + op.toRemove);
			};

			Operation.applyMulti = function (ops /*:Array<Operation_t>*/, doc /*:string*/)
			{
			    for (var i = ops.length - 1; i >= 0; i--) { doc = apply(ops[i], doc); }
			    return doc;
			};

			var invert = Operation.invert = function (op /*:Operation_t*/, doc /*:string*/) {
			    if (Common.PARANOIA) {
			        check(op);
			        Common.assert(typeof(doc) === 'string');
			        Common.assert(op.offset + op.toRemove <= doc.length);
			    }
			    return create(
			        op.offset,
			        op.toInsert.length,
			        // https://stackoverflow.com/a/31733628
			        (' ' + doc.substring(op.offset, op.offset + op.toRemove)).slice(1)
			    );
			};

			// see http://unicode.org/faq/utf_bom.html#utf16-7
			var surrogatePattern = /[\uD800-\uDBFF]|[\uDC00-\uDFFF]/;
			var hasSurrogate = Operation.hasSurrogate = function(str /*:string*/) {
			    return surrogatePattern.test(str);
			};

			/**
			 * ATTENTION: This function is not just a neat way to make patches smaller, it's
			 *            actually part of the ChainPad consensus rules, so if you have a clever
			 *            idea to make it a bit faster, it is going to cause ChainPad to reject
			 *            old patches, which means when you go to load the history of a pad, you're
			 *            sunk.
			 * tl;dr can't touch this
			 */
			Operation.simplify = function (op /*:Operation_t*/, doc /*:string*/) {
			    if (Common.PARANOIA) {
			        check(op);
			        Common.assert(typeof(doc) === 'string');
			        Common.assert(op.offset + op.toRemove <= doc.length);
			    }
			    var rop = invert(op, doc);

			    var minLen = Math.min(op.toInsert.length, rop.toInsert.length);
			    var i = 0;
			    while (i < minLen && rop.toInsert[i] === op.toInsert[i]) {
			        if (hasSurrogate(rop.toInsert[i]) || hasSurrogate(op.toInsert[i])) {
			            if (op.toInsert[i + 1] === rop.toInsert[i + 1]) {
			                i++;
			            } else {
			                break;
			            }
			        }
			        i++;
			    }
			    var opOffset = op.offset + i;
			    var opToRemove = op.toRemove - i;
			    var opToInsert = op.toInsert.substring(i);
			    var ropToInsert = rop.toInsert.substring(i);

			    if (ropToInsert.length === opToInsert.length) {
			        for (i = ropToInsert.length-1; i >= 0 && ropToInsert[i] === opToInsert[i]; i--) ;
			        opToInsert = opToInsert.substring(0, i+1);
			        opToRemove = i+1;
			    }

			    if (opToRemove === 0 && opToInsert.length === 0) { return null; }
			    return create(opOffset, opToRemove, opToInsert);
			};

			Operation.equals = function (opA /*:Operation_t*/, opB /*:Operation_t*/) {
			    return (opA.toRemove === opB.toRemove
			        && opA.toInsert === opB.toInsert
			        && opA.offset === opB.offset);
			};

			Operation.lengthChange = function (op /*:Operation_t*/)
			{
			    if (Common.PARANOIA) { check(op); }
			    return op.toInsert.length - op.toRemove;
			};

			/*
			 * @return the merged operation OR null if the result of the merger is a noop.
			 */
			Operation.merge = function (oldOpOrig /*:Operation_t*/, newOpOrig /*:Operation_t*/) {
			    if (Common.PARANOIA) {
			        check(newOpOrig);
			        check(oldOpOrig);
			    }

			    var oldOp_offset = oldOpOrig.offset;
			    var oldOp_toRemove = oldOpOrig.toRemove;
			    var oldOp_toInsert = oldOpOrig.toInsert;

			    var newOp_offset = newOpOrig.offset;
			    var newOp_toRemove = newOpOrig.toRemove;
			    var newOp_toInsert = newOpOrig.toInsert;

			    var offsetDiff = newOp_offset - oldOp_offset;

			    if (newOp_toRemove > 0) {
			        var origOldInsert = oldOp_toInsert;
			        oldOp_toInsert = (
			             oldOp_toInsert.substring(0,offsetDiff)
			           + oldOp_toInsert.substring(offsetDiff + newOp_toRemove)
			        );
			        newOp_toRemove -= (origOldInsert.length - oldOp_toInsert.length);
			        if (newOp_toRemove < 0) { newOp_toRemove = 0; }

			        oldOp_toRemove += newOp_toRemove;
			        newOp_toRemove = 0;
			    }

			    if (offsetDiff < 0) {
			        oldOp_offset += offsetDiff;
			        oldOp_toInsert = newOp_toInsert + oldOp_toInsert;

			    } else if (oldOp_toInsert.length === offsetDiff) {
			        oldOp_toInsert = oldOp_toInsert + newOp_toInsert;

			    } else if (oldOp_toInsert.length > offsetDiff) {
			        oldOp_toInsert = (
			            oldOp_toInsert.substring(0,offsetDiff)
			          + newOp_toInsert
			          + oldOp_toInsert.substring(offsetDiff)
			        );
			    } else {
			        throw new Error("should never happen\n" +
			                        JSON.stringify([oldOpOrig,newOpOrig], null, '  '));
			    }

			    if (oldOp_toInsert === '' && oldOp_toRemove === 0) { return null; }

			    return create(oldOp_offset, oldOp_toRemove, oldOp_toInsert);
			};

			/**
			 * If the new operation deletes what the old op inserted or inserts content in the middle of
			 * the old op's content or if they abbut one another, they should be merged.
			 */
			Operation.shouldMerge = function (oldOp /*:Operation_t*/, newOp /*:Operation_t*/)
			{
			    if (Common.PARANOIA) {
			        check(oldOp);
			        check(newOp);
			    }
			    if (newOp.offset < oldOp.offset) {
			        return (oldOp.offset <= (newOp.offset + newOp.toRemove));
			    } else {
			        return (newOp.offset <= (oldOp.offset + oldOp.toInsert.length));
			    }
			};

			/**
			 * Rebase newOp against oldOp.
			 *
			 * @param oldOp the eariler operation to have happened.
			 * @param newOp the later operation to have happened (in time).
			 * @return either the untouched newOp if it need not be rebased,
			 *                the rebased clone of newOp if it needs rebasing, or
			 *                null if newOp and oldOp must be merged.
			 */
			Operation.rebase = function (oldOp /*:Operation_t*/, newOp /*:Operation_t*/) {
			    if (Common.PARANOIA) {
			        check(oldOp);
			        check(newOp);
			    }
			    if (newOp.offset < oldOp.offset) { return newOp; }
			    return create(
			        newOp.offset + oldOp.toRemove - oldOp.toInsert.length,
			        newOp.toRemove,
			        newOp.toInsert
			    );
			};

			/** Used for testing. */
			Operation.random = function (docLength /*:number*/) {
			    Common.assert(Common.isUint(docLength));
			    var offset = Math.floor(Math.random() * 100000000 % docLength) || 0;
			    var toRemove = Math.floor(Math.random() * 100000000 % (docLength - offset)) || 0;
			    var toInsert = '';
			    do {
			        toInsert = Common.randomASCII(Math.floor(Math.random() * 20));
			    } while (toRemove === 0 && toInsert === '');
			    return create(offset, toRemove, toInsert);
			};

			Object.freeze(module.exports);

			},
			"sha256/hash.js": function(module, exports, require){
			/*
			 * Copyright 2024 XWiki SAS
			 *
			 * This is free software; you can redistribute it and/or modify it
			 * under the terms of the GNU Lesser General Public License as
			 * published by the Free Software Foundation; either version 2.1 of
			 * the License, or (at your option) any later version.
			 *
			 * This software is distributed in the hope that it will be useful,
			 * but WITHOUT ANY WARRANTY; without even the implied warranty of
			 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
			 * Lesser General Public License for more details.
			 *
			 * You should have received a copy of the GNU Lesser General Public
			 * License along with this software; if not, write to the Free
			 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
			 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
			 */
			var Utils = require('./utils.js');

			function hash_reset () {
			    this.result = null;
			    this.pos = 0;
			    this.len = 0;

			    this.asm.reset();

			    return this;
			}

			function hash_process ( data ) {
			    if ( this.result !== null )
			        throw new IllegalStateError("state must be reset before processing new data");

			    if ( Utils.is_string(data) )
			        data = Utils.string_to_bytes(data);

			    if ( Utils.is_buffer(data) )
			        data = new Uint8Array(data);

			    if ( !Utils.is_bytes(data) )
			        throw new TypeError("data isn't of expected type");

			    var asm = this.asm,
			        heap = this.heap,
			        hpos = this.pos,
			        hlen = this.len,
			        dpos = 0,
			        dlen = data.length,
			        wlen = 0;

			    while ( dlen > 0 ) {
			        wlen = Utils._heap_write( heap, hpos+hlen, data, dpos, dlen );
			        hlen += wlen;
			        dpos += wlen;
			        dlen -= wlen;

			        wlen = asm.process( hpos, hlen );

			        hpos += wlen;
			        hlen -= wlen;

			        if ( !hlen ) hpos = 0;
			    }

			    this.pos = hpos;
			    this.len = hlen;

			    return this;
			}

			function hash_finish () {
			    if ( this.result !== null )
			        throw new IllegalStateError("state must be reset before processing new data");

			    this.asm.finish( this.pos, this.len, 0 );

			    this.result = new Uint8Array(this.HASH_SIZE);
			    this.result.set( this.heap.subarray( 0, this.HASH_SIZE ) );

			    this.pos = 0;
			    this.len = 0;

			    return this;
			}

			module.exports.hash_reset = hash_reset;
			module.exports.hash_process = hash_process;
			module.exports.hash_finish = hash_finish;

			},
			"sha256/utils.js": function(module, exports, require){
			/*
			 * Copyright 2024 XWiki SAS
			 *
			 * This is free software; you can redistribute it and/or modify it
			 * under the terms of the GNU Lesser General Public License as
			 * published by the Free Software Foundation; either version 2.1 of
			 * the License, or (at your option) any later version.
			 *
			 * This software is distributed in the hope that it will be useful,
			 * but WITHOUT ANY WARRANTY; without even the implied warranty of
			 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
			 * Lesser General Public License for more details.
			 *
			 * You should have received a copy of the GNU Lesser General Public
			 * License along with this software; if not, write to the Free
			 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
			 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
			 */
			//var FloatArray = global.Float64Array || global.Float32Array; // make PhantomJS happy

			var string_to_bytes = module.exports.string_to_bytes = function( str, utf8 ) {
			    utf8 = !!utf8;

			    var len = str.length,
			        bytes = new Uint8Array( utf8 ? 4*len : len );

			    for ( var i = 0, j = 0; i < len; i++ ) {
			        var c = str.charCodeAt(i);

			        if ( utf8 && 0xd800 <= c && c <= 0xdbff ) {
			            if ( ++i >= len ) throw new Error( "Malformed string, low surrogate expected at position " + i );
			            c = ( (c ^ 0xd800) << 10 ) | 0x10000 | ( str.charCodeAt(i) ^ 0xdc00 );
			        }
			        else if ( !utf8 && c >>> 8 ) {
			            throw new Error("Wide characters are not allowed.");
			        }

			        if ( !utf8 || c <= 0x7f ) {
			            bytes[j++] = c;
			        }
			        else if ( c <= 0x7ff ) {
			            bytes[j++] = 0xc0 | (c >> 6);
			            bytes[j++] = 0x80 | (c & 0x3f);
			        }
			        else if ( c <= 0xffff ) {
			            bytes[j++] = 0xe0 | (c >> 12);
			            bytes[j++] = 0x80 | (c >> 6 & 0x3f);
			            bytes[j++] = 0x80 | (c & 0x3f);
			        }
			        else {
			            bytes[j++] = 0xf0 | (c >> 18);
			            bytes[j++] = 0x80 | (c >> 12 & 0x3f);
			            bytes[j++] = 0x80 | (c >> 6 & 0x3f);
			            bytes[j++] = 0x80 | (c & 0x3f);
			        }
			    }

			    return bytes.subarray(0, j);
			};

			module.exports.hex_to_bytes = function( str ) {
			    var len = str.length;
			    if ( len & 1 ) {
			        str = '0'+str;
			        len++;
			    }
			    var bytes = new Uint8Array(len>>1);
			    for ( var i = 0; i < len; i += 2 ) {
			        bytes[i>>1] = parseInt( str.substr( i, 2), 16 );
			    }
			    return bytes;
			};

			module.exports.base64_to_bytes = function( str ) {
			    return string_to_bytes( atob( str ) );
			};

			var bytes_to_string = module.exports.bytes_to_string = function( bytes, utf8 ) {
			    utf8 = !!utf8;

			    var len = bytes.length,
			        chars = new Array(len);

			    for ( var i = 0, j = 0; i < len; i++ ) {
			        var b = bytes[i];
			        if ( !utf8 || b < 128 ) {
			            chars[j++] = b;
			        }
			        else if ( b >= 192 && b < 224 && i+1 < len ) {
			            chars[j++] = ( (b & 0x1f) << 6 ) | (bytes[++i] & 0x3f);
			        }
			        else if ( b >= 224 && b < 240 && i+2 < len ) {
			            chars[j++] = ( (b & 0xf) << 12 ) | ( (bytes[++i] & 0x3f) << 6 ) | (bytes[++i] & 0x3f);
			        }
			        else if ( b >= 240 && b < 248 && i+3 < len ) {
			            var c = ( (b & 7) << 18 ) | ( (bytes[++i] & 0x3f) << 12 ) | ( (bytes[++i] & 0x3f) << 6 ) | (bytes[++i] & 0x3f);
			            if ( c <= 0xffff ) {
			                chars[j++] = c;
			            }
			            else {
			                c ^= 0x10000;
			                chars[j++] = 0xd800 | (c >> 10);
			                chars[j++] = 0xdc00 | (c & 0x3ff);
			            }
			        }
			        else {
			            throw new Error("Malformed UTF8 character at byte offset " + i);
			        }
			    }

			    var str = '',
			        bs = 16384;
			    for ( var _i = 0; _i < j; _i += bs ) {
			        str += String.fromCharCode.apply( String, chars.slice( _i, _i+bs <= j ? _i+bs : j ) );
			    }

			    return str;
			};

			module.exports.bytes_to_hex = function( arr ) {
			    var str = '';
			    for ( var i = 0; i < arr.length; i++ ) {
			        var h = ( arr[i] & 0xff ).toString(16);
			        if ( h.length < 2 ) str += '0';
			        str += h;
			    }
			    return str;
			};

			module.exports.bytes_to_base64 = function( arr ) {
			    return btoa( bytes_to_string(arr) );
			};

			module.exports.pow2_ceil = function( a ) {
			    a -= 1;
			    a |= a >>> 1;
			    a |= a >>> 2;
			    a |= a >>> 4;
			    a |= a >>> 8;
			    a |= a >>> 16;
			    a += 1;
			    return a;
			};

			module.exports.is_number = function( a ) {
			    return ( typeof a === 'number' );
			};

			module.exports.is_string = function( a ) {
			    return ( typeof a === 'string' );
			};

			module.exports.is_buffer = function( a ) {
			    return ( a instanceof ArrayBuffer );
			};

			module.exports.is_bytes = function( a ) {
			    return ( a instanceof Uint8Array );
			};

			module.exports.is_typed_array = function( a ) {
			    return ( a instanceof Int8Array ) || ( a instanceof Uint8Array )
			        || ( a instanceof Int16Array ) || ( a instanceof Uint16Array )
			        || ( a instanceof Int32Array ) || ( a instanceof Uint32Array )
			        || ( a instanceof Float32Array )
			        || ( a instanceof Float64Array );
			};

			module.exports._heap_init = function( constructor, options ) {
			    var heap = options.heap,
			        size = heap ? heap.byteLength : options.heapSize || 65536;

			    if ( size & 0xfff || size <= 0 )
			        throw new Error("heap size must be a positive integer and a multiple of 4096");

			    heap = heap || new constructor( new ArrayBuffer(size) );

			    return heap;
			};

			module.exports._heap_write = function( heap, hpos, data, dpos, dlen ) {
			    var hlen = heap.length - hpos,
			        wlen = ( hlen < dlen ) ? hlen : dlen;

			    heap.set( data.subarray( dpos, dpos+wlen ), hpos );

			    return wlen;
			};

			},
			"sha256/sha256.js": function(module, exports, require){
			/*
			 * Copyright 2024 XWiki SAS
			 *
			 * This is free software; you can redistribute it and/or modify it
			 * under the terms of the GNU Lesser General Public License as
			 * published by the Free Software Foundation; either version 2.1 of
			 * the License, or (at your option) any later version.
			 *
			 * This software is distributed in the hope that it will be useful,
			 * but WITHOUT ANY WARRANTY; without even the implied warranty of
			 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
			 * Lesser General Public License for more details.
			 *
			 * You should have received a copy of the GNU Lesser General Public
			 * License along with this software; if not, write to the Free
			 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
			 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
			 */
			var Utils = require('./utils.js');
			var Hash = require('./hash.js');
			var Asm = require('./sha256.asm.js');

			var _sha256_block_size = 64,
			    _sha256_hash_size = 32;

			function sha256_constructor ( options ) {
			    options = options || {};

			    this.heap = Utils._heap_init( Uint8Array, options );
			    this.asm = options.asm || Asm.sha256_asm( { Uint8Array: Uint8Array }, null, this.heap.buffer );

			    this.BLOCK_SIZE = _sha256_block_size;
			    this.HASH_SIZE = _sha256_hash_size;

			    this.reset();
			}

			sha256_constructor.BLOCK_SIZE = _sha256_block_size;
			sha256_constructor.HASH_SIZE = _sha256_hash_size;
			var sha256_prototype = sha256_constructor.prototype;
			sha256_prototype.reset =   Hash.hash_reset;
			sha256_prototype.process = Hash.hash_process;
			sha256_prototype.finish =  Hash.hash_finish;

			var sha256_instance = null;

			function get_sha256_instance () {
			    if ( sha256_instance === null ) sha256_instance = new sha256_constructor( { heapSize: 0x100000 } );
			    return sha256_instance;
			}

			module.exports.get_sha256_instance = get_sha256_instance;
			module.exports.sha256_constructor = sha256_constructor;

			},
			"sha256/exports.js": function(module, exports, require){
			/*
			 * Copyright 2024 XWiki SAS
			 *
			 * This is free software; you can redistribute it and/or modify it
			 * under the terms of the GNU Lesser General Public License as
			 * published by the Free Software Foundation; either version 2.1 of
			 * the License, or (at your option) any later version.
			 *
			 * This software is distributed in the hope that it will be useful,
			 * but WITHOUT ANY WARRANTY; without even the implied warranty of
			 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
			 * Lesser General Public License for more details.
			 *
			 * You should have received a copy of the GNU Lesser General Public
			 * License along with this software; if not, write to the Free
			 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
			 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
			 */
			var Sha256 = require('./sha256.js');
			var Utils = require('./utils.js');

			/**
			 * SHA256 exports
			 */

			function sha256_bytes ( data ) {
			    if ( data === undefined ) throw new SyntaxError("data required");
			    return Sha256.get_sha256_instance().reset().process(data).finish().result;
			}

			function sha256_hex ( data ) {
			    var result = sha256_bytes(data);
			    return Utils.bytes_to_hex(result);
			}

			function sha256_base64 ( data ) {
			    var result = sha256_bytes(data);
			    return Utils.bytes_to_base64(result);
			}

			Sha256.sha256_constructor.bytes = sha256_bytes;
			Sha256.sha256_constructor.hex = sha256_hex;
			Sha256.sha256_constructor.base64 = sha256_base64;

			//exports.SHA256 = sha256_constructor;
			module.exports = Sha256.sha256_constructor;

			},
			"sha256/sha256.asm.js": function(module, exports, require){
			/*
			 * Copyright 2024 XWiki SAS
			 *
			 * This is free software; you can redistribute it and/or modify it
			 * under the terms of the GNU Lesser General Public License as
			 * published by the Free Software Foundation; either version 2.1 of
			 * the License, or (at your option) any later version.
			 *
			 * This software is distributed in the hope that it will be useful,
			 * but WITHOUT ANY WARRANTY; without even the implied warranty of
			 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
			 * Lesser General Public License for more details.
			 *
			 * You should have received a copy of the GNU Lesser General Public
			 * License along with this software; if not, write to the Free
			 * Software Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA
			 * 02110-1301 USA, or see the FSF site: http://www.fsf.org.
			 */
			module.exports.sha256_asm = function sha256_asm ( stdlib, foreign, buffer ) {
			    "use asm";

			    // SHA256 state
			    var H0 = 0, H1 = 0, H2 = 0, H3 = 0, H4 = 0, H5 = 0, H6 = 0, H7 = 0,
			        TOTAL0 = 0, TOTAL1 = 0;

			    // HMAC state
			    var I0 = 0, I1 = 0, I2 = 0, I3 = 0, I4 = 0, I5 = 0, I6 = 0, I7 = 0,
			        O0 = 0, O1 = 0, O2 = 0, O3 = 0, O4 = 0, O5 = 0, O6 = 0, O7 = 0;

			    // I/O buffer
			    var HEAP = new stdlib.Uint8Array(buffer);

			    function _core ( w0, w1, w2, w3, w4, w5, w6, w7, w8, w9, w10, w11, w12, w13, w14, w15 ) {
			        w0 = w0|0;
			        w1 = w1|0;
			        w2 = w2|0;
			        w3 = w3|0;
			        w4 = w4|0;
			        w5 = w5|0;
			        w6 = w6|0;
			        w7 = w7|0;
			        w8 = w8|0;
			        w9 = w9|0;
			        w10 = w10|0;
			        w11 = w11|0;
			        w12 = w12|0;
			        w13 = w13|0;
			        w14 = w14|0;
			        w15 = w15|0;

			        var a = 0, b = 0, c = 0, d = 0, e = 0, f = 0, g = 0, h = 0,
			            t = 0;

			        a = H0;
			        b = H1;
			        c = H2;
			        d = H3;
			        e = H4;
			        f = H5;
			        g = H6;
			        h = H7;

			        // 0
			        t = ( w0 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x428a2f98 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 1
			        t = ( w1 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x71374491 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 2
			        t = ( w2 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xb5c0fbcf )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 3
			        t = ( w3 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xe9b5dba5 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 4
			        t = ( w4 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x3956c25b )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 5
			        t = ( w5 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x59f111f1 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 6
			        t = ( w6 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x923f82a4 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 7
			        t = ( w7 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xab1c5ed5 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 8
			        t = ( w8 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xd807aa98 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 9
			        t = ( w9 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x12835b01 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 10
			        t = ( w10 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x243185be )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 11
			        t = ( w11 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x550c7dc3 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 12
			        t = ( w12 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x72be5d74 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 13
			        t = ( w13 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x80deb1fe )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 14
			        t = ( w14 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x9bdc06a7 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 15
			        t = ( w15 + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xc19bf174 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 16
			        w0 = t = ( ( w1>>>7  ^ w1>>>18 ^ w1>>>3  ^ w1<<25 ^ w1<<14 ) + ( w14>>>17 ^ w14>>>19 ^ w14>>>10 ^ w14<<15 ^ w14<<13 ) + w0 + w9 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xe49b69c1 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 17
			        w1 = t = ( ( w2>>>7  ^ w2>>>18 ^ w2>>>3  ^ w2<<25 ^ w2<<14 ) + ( w15>>>17 ^ w15>>>19 ^ w15>>>10 ^ w15<<15 ^ w15<<13 ) + w1 + w10 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xefbe4786 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 18
			        w2 = t = ( ( w3>>>7  ^ w3>>>18 ^ w3>>>3  ^ w3<<25 ^ w3<<14 ) + ( w0>>>17 ^ w0>>>19 ^ w0>>>10 ^ w0<<15 ^ w0<<13 ) + w2 + w11 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x0fc19dc6 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 19
			        w3 = t = ( ( w4>>>7  ^ w4>>>18 ^ w4>>>3  ^ w4<<25 ^ w4<<14 ) + ( w1>>>17 ^ w1>>>19 ^ w1>>>10 ^ w1<<15 ^ w1<<13 ) + w3 + w12 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x240ca1cc )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 20
			        w4 = t = ( ( w5>>>7  ^ w5>>>18 ^ w5>>>3  ^ w5<<25 ^ w5<<14 ) + ( w2>>>17 ^ w2>>>19 ^ w2>>>10 ^ w2<<15 ^ w2<<13 ) + w4 + w13 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x2de92c6f )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 21
			        w5 = t = ( ( w6>>>7  ^ w6>>>18 ^ w6>>>3  ^ w6<<25 ^ w6<<14 ) + ( w3>>>17 ^ w3>>>19 ^ w3>>>10 ^ w3<<15 ^ w3<<13 ) + w5 + w14 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x4a7484aa )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 22
			        w6 = t = ( ( w7>>>7  ^ w7>>>18 ^ w7>>>3  ^ w7<<25 ^ w7<<14 ) + ( w4>>>17 ^ w4>>>19 ^ w4>>>10 ^ w4<<15 ^ w4<<13 ) + w6 + w15 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x5cb0a9dc )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 23
			        w7 = t = ( ( w8>>>7  ^ w8>>>18 ^ w8>>>3  ^ w8<<25 ^ w8<<14 ) + ( w5>>>17 ^ w5>>>19 ^ w5>>>10 ^ w5<<15 ^ w5<<13 ) + w7 + w0 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x76f988da )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 24
			        w8 = t = ( ( w9>>>7  ^ w9>>>18 ^ w9>>>3  ^ w9<<25 ^ w9<<14 ) + ( w6>>>17 ^ w6>>>19 ^ w6>>>10 ^ w6<<15 ^ w6<<13 ) + w8 + w1 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x983e5152 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 25
			        w9 = t = ( ( w10>>>7  ^ w10>>>18 ^ w10>>>3  ^ w10<<25 ^ w10<<14 ) + ( w7>>>17 ^ w7>>>19 ^ w7>>>10 ^ w7<<15 ^ w7<<13 ) + w9 + w2 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xa831c66d )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 26
			        w10 = t = ( ( w11>>>7  ^ w11>>>18 ^ w11>>>3  ^ w11<<25 ^ w11<<14 ) + ( w8>>>17 ^ w8>>>19 ^ w8>>>10 ^ w8<<15 ^ w8<<13 ) + w10 + w3 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xb00327c8 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 27
			        w11 = t = ( ( w12>>>7  ^ w12>>>18 ^ w12>>>3  ^ w12<<25 ^ w12<<14 ) + ( w9>>>17 ^ w9>>>19 ^ w9>>>10 ^ w9<<15 ^ w9<<13 ) + w11 + w4 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xbf597fc7 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 28
			        w12 = t = ( ( w13>>>7  ^ w13>>>18 ^ w13>>>3  ^ w13<<25 ^ w13<<14 ) + ( w10>>>17 ^ w10>>>19 ^ w10>>>10 ^ w10<<15 ^ w10<<13 ) + w12 + w5 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xc6e00bf3 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 29
			        w13 = t = ( ( w14>>>7  ^ w14>>>18 ^ w14>>>3  ^ w14<<25 ^ w14<<14 ) + ( w11>>>17 ^ w11>>>19 ^ w11>>>10 ^ w11<<15 ^ w11<<13 ) + w13 + w6 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xd5a79147 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 30
			        w14 = t = ( ( w15>>>7  ^ w15>>>18 ^ w15>>>3  ^ w15<<25 ^ w15<<14 ) + ( w12>>>17 ^ w12>>>19 ^ w12>>>10 ^ w12<<15 ^ w12<<13 ) + w14 + w7 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x06ca6351 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 31
			        w15 = t = ( ( w0>>>7  ^ w0>>>18 ^ w0>>>3  ^ w0<<25 ^ w0<<14 ) + ( w13>>>17 ^ w13>>>19 ^ w13>>>10 ^ w13<<15 ^ w13<<13 ) + w15 + w8 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x14292967 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 32
			        w0 = t = ( ( w1>>>7  ^ w1>>>18 ^ w1>>>3  ^ w1<<25 ^ w1<<14 ) + ( w14>>>17 ^ w14>>>19 ^ w14>>>10 ^ w14<<15 ^ w14<<13 ) + w0 + w9 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x27b70a85 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 33
			        w1 = t = ( ( w2>>>7  ^ w2>>>18 ^ w2>>>3  ^ w2<<25 ^ w2<<14 ) + ( w15>>>17 ^ w15>>>19 ^ w15>>>10 ^ w15<<15 ^ w15<<13 ) + w1 + w10 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x2e1b2138 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 34
			        w2 = t = ( ( w3>>>7  ^ w3>>>18 ^ w3>>>3  ^ w3<<25 ^ w3<<14 ) + ( w0>>>17 ^ w0>>>19 ^ w0>>>10 ^ w0<<15 ^ w0<<13 ) + w2 + w11 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x4d2c6dfc )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 35
			        w3 = t = ( ( w4>>>7  ^ w4>>>18 ^ w4>>>3  ^ w4<<25 ^ w4<<14 ) + ( w1>>>17 ^ w1>>>19 ^ w1>>>10 ^ w1<<15 ^ w1<<13 ) + w3 + w12 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x53380d13 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 36
			        w4 = t = ( ( w5>>>7  ^ w5>>>18 ^ w5>>>3  ^ w5<<25 ^ w5<<14 ) + ( w2>>>17 ^ w2>>>19 ^ w2>>>10 ^ w2<<15 ^ w2<<13 ) + w4 + w13 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x650a7354 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 37
			        w5 = t = ( ( w6>>>7  ^ w6>>>18 ^ w6>>>3  ^ w6<<25 ^ w6<<14 ) + ( w3>>>17 ^ w3>>>19 ^ w3>>>10 ^ w3<<15 ^ w3<<13 ) + w5 + w14 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x766a0abb )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 38
			        w6 = t = ( ( w7>>>7  ^ w7>>>18 ^ w7>>>3  ^ w7<<25 ^ w7<<14 ) + ( w4>>>17 ^ w4>>>19 ^ w4>>>10 ^ w4<<15 ^ w4<<13 ) + w6 + w15 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x81c2c92e )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 39
			        w7 = t = ( ( w8>>>7  ^ w8>>>18 ^ w8>>>3  ^ w8<<25 ^ w8<<14 ) + ( w5>>>17 ^ w5>>>19 ^ w5>>>10 ^ w5<<15 ^ w5<<13 ) + w7 + w0 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x92722c85 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 40
			        w8 = t = ( ( w9>>>7  ^ w9>>>18 ^ w9>>>3  ^ w9<<25 ^ w9<<14 ) + ( w6>>>17 ^ w6>>>19 ^ w6>>>10 ^ w6<<15 ^ w6<<13 ) + w8 + w1 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xa2bfe8a1 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 41
			        w9 = t = ( ( w10>>>7  ^ w10>>>18 ^ w10>>>3  ^ w10<<25 ^ w10<<14 ) + ( w7>>>17 ^ w7>>>19 ^ w7>>>10 ^ w7<<15 ^ w7<<13 ) + w9 + w2 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xa81a664b )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 42
			        w10 = t = ( ( w11>>>7  ^ w11>>>18 ^ w11>>>3  ^ w11<<25 ^ w11<<14 ) + ( w8>>>17 ^ w8>>>19 ^ w8>>>10 ^ w8<<15 ^ w8<<13 ) + w10 + w3 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xc24b8b70 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 43
			        w11 = t = ( ( w12>>>7  ^ w12>>>18 ^ w12>>>3  ^ w12<<25 ^ w12<<14 ) + ( w9>>>17 ^ w9>>>19 ^ w9>>>10 ^ w9<<15 ^ w9<<13 ) + w11 + w4 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xc76c51a3 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 44
			        w12 = t = ( ( w13>>>7  ^ w13>>>18 ^ w13>>>3  ^ w13<<25 ^ w13<<14 ) + ( w10>>>17 ^ w10>>>19 ^ w10>>>10 ^ w10<<15 ^ w10<<13 ) + w12 + w5 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xd192e819 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 45
			        w13 = t = ( ( w14>>>7  ^ w14>>>18 ^ w14>>>3  ^ w14<<25 ^ w14<<14 ) + ( w11>>>17 ^ w11>>>19 ^ w11>>>10 ^ w11<<15 ^ w11<<13 ) + w13 + w6 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xd6990624 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 46
			        w14 = t = ( ( w15>>>7  ^ w15>>>18 ^ w15>>>3  ^ w15<<25 ^ w15<<14 ) + ( w12>>>17 ^ w12>>>19 ^ w12>>>10 ^ w12<<15 ^ w12<<13 ) + w14 + w7 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xf40e3585 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 47
			        w15 = t = ( ( w0>>>7  ^ w0>>>18 ^ w0>>>3  ^ w0<<25 ^ w0<<14 ) + ( w13>>>17 ^ w13>>>19 ^ w13>>>10 ^ w13<<15 ^ w13<<13 ) + w15 + w8 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x106aa070 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 48
			        w0 = t = ( ( w1>>>7  ^ w1>>>18 ^ w1>>>3  ^ w1<<25 ^ w1<<14 ) + ( w14>>>17 ^ w14>>>19 ^ w14>>>10 ^ w14<<15 ^ w14<<13 ) + w0 + w9 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x19a4c116 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 49
			        w1 = t = ( ( w2>>>7  ^ w2>>>18 ^ w2>>>3  ^ w2<<25 ^ w2<<14 ) + ( w15>>>17 ^ w15>>>19 ^ w15>>>10 ^ w15<<15 ^ w15<<13 ) + w1 + w10 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x1e376c08 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 50
			        w2 = t = ( ( w3>>>7  ^ w3>>>18 ^ w3>>>3  ^ w3<<25 ^ w3<<14 ) + ( w0>>>17 ^ w0>>>19 ^ w0>>>10 ^ w0<<15 ^ w0<<13 ) + w2 + w11 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x2748774c )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 51
			        w3 = t = ( ( w4>>>7  ^ w4>>>18 ^ w4>>>3  ^ w4<<25 ^ w4<<14 ) + ( w1>>>17 ^ w1>>>19 ^ w1>>>10 ^ w1<<15 ^ w1<<13 ) + w3 + w12 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x34b0bcb5 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 52
			        w4 = t = ( ( w5>>>7  ^ w5>>>18 ^ w5>>>3  ^ w5<<25 ^ w5<<14 ) + ( w2>>>17 ^ w2>>>19 ^ w2>>>10 ^ w2<<15 ^ w2<<13 ) + w4 + w13 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x391c0cb3 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 53
			        w5 = t = ( ( w6>>>7  ^ w6>>>18 ^ w6>>>3  ^ w6<<25 ^ w6<<14 ) + ( w3>>>17 ^ w3>>>19 ^ w3>>>10 ^ w3<<15 ^ w3<<13 ) + w5 + w14 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x4ed8aa4a )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 54
			        w6 = t = ( ( w7>>>7  ^ w7>>>18 ^ w7>>>3  ^ w7<<25 ^ w7<<14 ) + ( w4>>>17 ^ w4>>>19 ^ w4>>>10 ^ w4<<15 ^ w4<<13 ) + w6 + w15 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x5b9cca4f )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 55
			        w7 = t = ( ( w8>>>7  ^ w8>>>18 ^ w8>>>3  ^ w8<<25 ^ w8<<14 ) + ( w5>>>17 ^ w5>>>19 ^ w5>>>10 ^ w5<<15 ^ w5<<13 ) + w7 + w0 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x682e6ff3 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 56
			        w8 = t = ( ( w9>>>7  ^ w9>>>18 ^ w9>>>3  ^ w9<<25 ^ w9<<14 ) + ( w6>>>17 ^ w6>>>19 ^ w6>>>10 ^ w6<<15 ^ w6<<13 ) + w8 + w1 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x748f82ee )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 57
			        w9 = t = ( ( w10>>>7  ^ w10>>>18 ^ w10>>>3  ^ w10<<25 ^ w10<<14 ) + ( w7>>>17 ^ w7>>>19 ^ w7>>>10 ^ w7<<15 ^ w7<<13 ) + w9 + w2 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x78a5636f )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 58
			        w10 = t = ( ( w11>>>7  ^ w11>>>18 ^ w11>>>3  ^ w11<<25 ^ w11<<14 ) + ( w8>>>17 ^ w8>>>19 ^ w8>>>10 ^ w8<<15 ^ w8<<13 ) + w10 + w3 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x84c87814 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 59
			        w11 = t = ( ( w12>>>7  ^ w12>>>18 ^ w12>>>3  ^ w12<<25 ^ w12<<14 ) + ( w9>>>17 ^ w9>>>19 ^ w9>>>10 ^ w9<<15 ^ w9<<13 ) + w11 + w4 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x8cc70208 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 60
			        w12 = t = ( ( w13>>>7  ^ w13>>>18 ^ w13>>>3  ^ w13<<25 ^ w13<<14 ) + ( w10>>>17 ^ w10>>>19 ^ w10>>>10 ^ w10<<15 ^ w10<<13 ) + w12 + w5 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0x90befffa )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 61
			        w13 = t = ( ( w14>>>7  ^ w14>>>18 ^ w14>>>3  ^ w14<<25 ^ w14<<14 ) + ( w11>>>17 ^ w11>>>19 ^ w11>>>10 ^ w11<<15 ^ w11<<13 ) + w13 + w6 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xa4506ceb )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 62
			        w14 = t = ( ( w15>>>7  ^ w15>>>18 ^ w15>>>3  ^ w15<<25 ^ w15<<14 ) + ( w12>>>17 ^ w12>>>19 ^ w12>>>10 ^ w12<<15 ^ w12<<13 ) + w14 + w7 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xbef9a3f7 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        // 63
			        w15 = t = ( ( w0>>>7  ^ w0>>>18 ^ w0>>>3  ^ w0<<25 ^ w0<<14 ) + ( w13>>>17 ^ w13>>>19 ^ w13>>>10 ^ w13<<15 ^ w13<<13 ) + w15 + w8 )|0;
			        t = ( t + h + ( e>>>6 ^ e>>>11 ^ e>>>25 ^ e<<26 ^ e<<21 ^ e<<7 ) +  ( g ^ e & (f^g) ) + 0xc67178f2 )|0;
			        h = g; g = f; f = e; e = ( d + t )|0; d = c; c = b; b = a;
			        a = ( t + ( (b & c) ^ ( d & (b ^ c) ) ) + ( b>>>2 ^ b>>>13 ^ b>>>22 ^ b<<30 ^ b<<19 ^ b<<10 ) )|0;

			        H0 = ( H0 + a )|0;
			        H1 = ( H1 + b )|0;
			        H2 = ( H2 + c )|0;
			        H3 = ( H3 + d )|0;
			        H4 = ( H4 + e )|0;
			        H5 = ( H5 + f )|0;
			        H6 = ( H6 + g )|0;
			        H7 = ( H7 + h )|0;
			    }

			    function _core_heap ( offset ) {
			        offset = offset|0;

			        _core(
			            HEAP[offset|0]<<24 | HEAP[offset|1]<<16 | HEAP[offset|2]<<8 | HEAP[offset|3],
			            HEAP[offset|4]<<24 | HEAP[offset|5]<<16 | HEAP[offset|6]<<8 | HEAP[offset|7],
			            HEAP[offset|8]<<24 | HEAP[offset|9]<<16 | HEAP[offset|10]<<8 | HEAP[offset|11],
			            HEAP[offset|12]<<24 | HEAP[offset|13]<<16 | HEAP[offset|14]<<8 | HEAP[offset|15],
			            HEAP[offset|16]<<24 | HEAP[offset|17]<<16 | HEAP[offset|18]<<8 | HEAP[offset|19],
			            HEAP[offset|20]<<24 | HEAP[offset|21]<<16 | HEAP[offset|22]<<8 | HEAP[offset|23],
			            HEAP[offset|24]<<24 | HEAP[offset|25]<<16 | HEAP[offset|26]<<8 | HEAP[offset|27],
			            HEAP[offset|28]<<24 | HEAP[offset|29]<<16 | HEAP[offset|30]<<8 | HEAP[offset|31],
			            HEAP[offset|32]<<24 | HEAP[offset|33]<<16 | HEAP[offset|34]<<8 | HEAP[offset|35],
			            HEAP[offset|36]<<24 | HEAP[offset|37]<<16 | HEAP[offset|38]<<8 | HEAP[offset|39],
			            HEAP[offset|40]<<24 | HEAP[offset|41]<<16 | HEAP[offset|42]<<8 | HEAP[offset|43],
			            HEAP[offset|44]<<24 | HEAP[offset|45]<<16 | HEAP[offset|46]<<8 | HEAP[offset|47],
			            HEAP[offset|48]<<24 | HEAP[offset|49]<<16 | HEAP[offset|50]<<8 | HEAP[offset|51],
			            HEAP[offset|52]<<24 | HEAP[offset|53]<<16 | HEAP[offset|54]<<8 | HEAP[offset|55],
			            HEAP[offset|56]<<24 | HEAP[offset|57]<<16 | HEAP[offset|58]<<8 | HEAP[offset|59],
			            HEAP[offset|60]<<24 | HEAP[offset|61]<<16 | HEAP[offset|62]<<8 | HEAP[offset|63]
			        );
			    }

			    // offset — multiple of 32
			    function _state_to_heap ( output ) {
			        output = output|0;

			        HEAP[output|0] = H0>>>24;
			        HEAP[output|1] = H0>>>16&255;
			        HEAP[output|2] = H0>>>8&255;
			        HEAP[output|3] = H0&255;
			        HEAP[output|4] = H1>>>24;
			        HEAP[output|5] = H1>>>16&255;
			        HEAP[output|6] = H1>>>8&255;
			        HEAP[output|7] = H1&255;
			        HEAP[output|8] = H2>>>24;
			        HEAP[output|9] = H2>>>16&255;
			        HEAP[output|10] = H2>>>8&255;
			        HEAP[output|11] = H2&255;
			        HEAP[output|12] = H3>>>24;
			        HEAP[output|13] = H3>>>16&255;
			        HEAP[output|14] = H3>>>8&255;
			        HEAP[output|15] = H3&255;
			        HEAP[output|16] = H4>>>24;
			        HEAP[output|17] = H4>>>16&255;
			        HEAP[output|18] = H4>>>8&255;
			        HEAP[output|19] = H4&255;
			        HEAP[output|20] = H5>>>24;
			        HEAP[output|21] = H5>>>16&255;
			        HEAP[output|22] = H5>>>8&255;
			        HEAP[output|23] = H5&255;
			        HEAP[output|24] = H6>>>24;
			        HEAP[output|25] = H6>>>16&255;
			        HEAP[output|26] = H6>>>8&255;
			        HEAP[output|27] = H6&255;
			        HEAP[output|28] = H7>>>24;
			        HEAP[output|29] = H7>>>16&255;
			        HEAP[output|30] = H7>>>8&255;
			        HEAP[output|31] = H7&255;
			    }

			    function reset () {
			        H0 = 0x6a09e667;
			        H1 = 0xbb67ae85;
			        H2 = 0x3c6ef372;
			        H3 = 0xa54ff53a;
			        H4 = 0x510e527f;
			        H5 = 0x9b05688c;
			        H6 = 0x1f83d9ab;
			        H7 = 0x5be0cd19;
			        TOTAL0 = TOTAL1 = 0;
			    }

			    function init ( h0, h1, h2, h3, h4, h5, h6, h7, total0, total1 ) {
			        h0 = h0|0;
			        h1 = h1|0;
			        h2 = h2|0;
			        h3 = h3|0;
			        h4 = h4|0;
			        h5 = h5|0;
			        h6 = h6|0;
			        h7 = h7|0;
			        total0 = total0|0;
			        total1 = total1|0;

			        H0 = h0;
			        H1 = h1;
			        H2 = h2;
			        H3 = h3;
			        H4 = h4;
			        H5 = h5;
			        H6 = h6;
			        H7 = h7;
			        TOTAL0 = total0;
			        TOTAL1 = total1;
			    }

			    // offset — multiple of 64
			    function process ( offset, length ) {
			        offset = offset|0;
			        length = length|0;

			        var hashed = 0;

			        if ( offset & 63 )
			            return -1;

			        while ( (length|0) >= 64 ) {
			            _core_heap(offset);

			            offset = ( offset + 64 )|0;
			            length = ( length - 64 )|0;

			            hashed = ( hashed + 64 )|0;
			        }

			        TOTAL0 = ( TOTAL0 + hashed )|0;
			        if ( TOTAL0>>>0 < hashed>>>0 ) TOTAL1 = ( TOTAL1 + 1 )|0;

			        return hashed|0;
			    }

			    // offset — multiple of 64
			    // output — multiple of 32
			    function finish ( offset, length, output ) {
			        offset = offset|0;
			        length = length|0;
			        output = output|0;

			        var hashed = 0,
			            i = 0;

			        if ( offset & 63 )
			            return -1;

			        if ( ~output )
			            if ( output & 31 )
			                return -1;

			        if ( (length|0) >= 64 ) {
			            hashed = process( offset, length )|0;
			            if ( (hashed|0) == -1 )
			                return -1;

			            offset = ( offset + hashed )|0;
			            length = ( length - hashed )|0;
			        }

			        hashed = ( hashed + length )|0;
			        TOTAL0 = ( TOTAL0 + length )|0;
			        if ( TOTAL0>>>0 < length>>>0 ) TOTAL1 = ( TOTAL1 + 1 )|0;

			        HEAP[offset|length] = 0x80;

			        if ( (length|0) >= 56 ) {
			            for ( i = (length+1)|0; (i|0) < 64; i = (i+1)|0 )
			                HEAP[offset|i] = 0x00;

			            _core_heap(offset);

			            length = 0;

			            HEAP[offset|0] = 0;
			        }

			        for ( i = (length+1)|0; (i|0) < 59; i = (i+1)|0 )
			            HEAP[offset|i] = 0;

			        HEAP[offset|56] = TOTAL1>>>21&255;
			        HEAP[offset|57] = TOTAL1>>>13&255;
			        HEAP[offset|58] = TOTAL1>>>5&255;
			        HEAP[offset|59] = TOTAL1<<3&255 | TOTAL0>>>29;
			        HEAP[offset|60] = TOTAL0>>>21&255;
			        HEAP[offset|61] = TOTAL0>>>13&255;
			        HEAP[offset|62] = TOTAL0>>>5&255;
			        HEAP[offset|63] = TOTAL0<<3&255;
			        _core_heap(offset);

			        if ( ~output )
			            _state_to_heap(output);

			        return hashed|0;
			    }

			    function hmac_reset () {
			        H0 = I0;
			        H1 = I1;
			        H2 = I2;
			        H3 = I3;
			        H4 = I4;
			        H5 = I5;
			        H6 = I6;
			        H7 = I7;
			        TOTAL0 = 64;
			        TOTAL1 = 0;
			    }

			    function _hmac_opad () {
			        H0 = O0;
			        H1 = O1;
			        H2 = O2;
			        H3 = O3;
			        H4 = O4;
			        H5 = O5;
			        H6 = O6;
			        H7 = O7;
			        TOTAL0 = 64;
			        TOTAL1 = 0;
			    }

			    function hmac_init ( p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10, p11, p12, p13, p14, p15 ) {
			        p0 = p0|0;
			        p1 = p1|0;
			        p2 = p2|0;
			        p3 = p3|0;
			        p4 = p4|0;
			        p5 = p5|0;
			        p6 = p6|0;
			        p7 = p7|0;
			        p8 = p8|0;
			        p9 = p9|0;
			        p10 = p10|0;
			        p11 = p11|0;
			        p12 = p12|0;
			        p13 = p13|0;
			        p14 = p14|0;
			        p15 = p15|0;

			        // opad
			        reset();
			        _core(
			            p0 ^ 0x5c5c5c5c,
			            p1 ^ 0x5c5c5c5c,
			            p2 ^ 0x5c5c5c5c,
			            p3 ^ 0x5c5c5c5c,
			            p4 ^ 0x5c5c5c5c,
			            p5 ^ 0x5c5c5c5c,
			            p6 ^ 0x5c5c5c5c,
			            p7 ^ 0x5c5c5c5c,
			            p8 ^ 0x5c5c5c5c,
			            p9 ^ 0x5c5c5c5c,
			            p10 ^ 0x5c5c5c5c,
			            p11 ^ 0x5c5c5c5c,
			            p12 ^ 0x5c5c5c5c,
			            p13 ^ 0x5c5c5c5c,
			            p14 ^ 0x5c5c5c5c,
			            p15 ^ 0x5c5c5c5c
			        );
			        O0 = H0;
			        O1 = H1;
			        O2 = H2;
			        O3 = H3;
			        O4 = H4;
			        O5 = H5;
			        O6 = H6;
			        O7 = H7;

			        // ipad
			        reset();
			        _core(
			            p0 ^ 0x36363636,
			            p1 ^ 0x36363636,
			            p2 ^ 0x36363636,
			            p3 ^ 0x36363636,
			            p4 ^ 0x36363636,
			            p5 ^ 0x36363636,
			            p6 ^ 0x36363636,
			            p7 ^ 0x36363636,
			            p8 ^ 0x36363636,
			            p9 ^ 0x36363636,
			            p10 ^ 0x36363636,
			            p11 ^ 0x36363636,
			            p12 ^ 0x36363636,
			            p13 ^ 0x36363636,
			            p14 ^ 0x36363636,
			            p15 ^ 0x36363636
			        );
			        I0 = H0;
			        I1 = H1;
			        I2 = H2;
			        I3 = H3;
			        I4 = H4;
			        I5 = H5;
			        I6 = H6;
			        I7 = H7;

			        TOTAL0 = 64;
			        TOTAL1 = 0;
			    }

			    // offset — multiple of 64
			    // output — multiple of 32
			    function hmac_finish ( offset, length, output ) {
			        offset = offset|0;
			        length = length|0;
			        output = output|0;

			        var t0 = 0, t1 = 0, t2 = 0, t3 = 0, t4 = 0, t5 = 0, t6 = 0, t7 = 0,
			            hashed = 0;

			        if ( offset & 63 )
			            return -1;

			        if ( ~output )
			            if ( output & 31 )
			                return -1;

			        hashed = finish( offset, length, -1 )|0;
			        t0 = H0, t1 = H1, t2 = H2, t3 = H3, t4 = H4, t5 = H5, t6 = H6, t7 = H7;

			        _hmac_opad();
			        _core( t0, t1, t2, t3, t4, t5, t6, t7, 0x80000000, 0, 0, 0, 0, 0, 0, 768 );

			        if ( ~output )
			            _state_to_heap(output);

			        return hashed|0;
			    }

			    // salt is assumed to be already processed
			    // offset — multiple of 64
			    // output — multiple of 32
			    function pbkdf2_generate_block ( offset, length, block, count, output ) {
			        offset = offset|0;
			        length = length|0;
			        block = block|0;
			        count = count|0;
			        output = output|0;

			        var h0 = 0, h1 = 0, h2 = 0, h3 = 0, h4 = 0, h5 = 0, h6 = 0, h7 = 0,
			            t0 = 0, t1 = 0, t2 = 0, t3 = 0, t4 = 0, t5 = 0, t6 = 0, t7 = 0;

			        if ( offset & 63 )
			            return -1;

			        if ( ~output )
			            if ( output & 31 )
			                return -1;

			        // pad block number into heap
			        // FIXME probable OOB write
			        HEAP[(offset+length)|0]   = block>>>24;
			        HEAP[(offset+length+1)|0] = block>>>16&255;
			        HEAP[(offset+length+2)|0] = block>>>8&255;
			        HEAP[(offset+length+3)|0] = block&255;

			        // finish first iteration
			        hmac_finish( offset, (length+4)|0, -1 )|0;
			        h0 = t0 = H0, h1 = t1 = H1, h2 = t2 = H2, h3 = t3 = H3, h4 = t4 = H4, h5 = t5 = H5, h6 = t6 = H6, h7 = t7 = H7;
			        count = (count-1)|0;

			        // perform the rest iterations
			        while ( (count|0) > 0 ) {
			            hmac_reset();
			            _core( t0, t1, t2, t3, t4, t5, t6, t7, 0x80000000, 0, 0, 0, 0, 0, 0, 768 );
			            t0 = H0, t1 = H1, t2 = H2, t3 = H3, t4 = H4, t5 = H5, t6 = H6, t7 = H7;

			            _hmac_opad();
			            _core( t0, t1, t2, t3, t4, t5, t6, t7, 0x80000000, 0, 0, 0, 0, 0, 0, 768 );
			            t0 = H0, t1 = H1, t2 = H2, t3 = H3, t4 = H4, t5 = H5, t6 = H6, t7 = H7;

			            h0 = h0 ^ H0;
			            h1 = h1 ^ H1;
			            h2 = h2 ^ H2;
			            h3 = h3 ^ H3;
			            h4 = h4 ^ H4;
			            h5 = h5 ^ H5;
			            h6 = h6 ^ H6;
			            h7 = h7 ^ H7;

			            count = (count-1)|0;
			        }

			        H0 = h0;
			        H1 = h1;
			        H2 = h2;
			        H3 = h3;
			        H4 = h4;
			        H5 = h5;
			        H6 = h6;
			        H7 = h7;

			        if ( ~output )
			            _state_to_heap(output);

			        return 0;
			    }

			    return {
			        // SHA256
			        reset: reset,
			        init: init,
			        process: process,
			        finish: finish,

			        // HMAC-SHA256
			        hmac_reset: hmac_reset,
			        hmac_init: hmac_init,
			        hmac_finish: hmac_finish,

			        // PBKDF2-HMAC-SHA256
			        pbkdf2_generate_block: pbkdf2_generate_block
			    }
			};

			},
			"transform/TextTransformer.js": function(module, exports, require){

			/*::
			import type { Operation_t } from '../Operation'
			*/
			var Operation = require('../Operation');
			var Common = require('../Common');

			var transformOp0 = function (
			    toTransform /*:Operation_t*/,
			    transformBy /*:Operation_t*/)
			{
			    if (toTransform.offset > transformBy.offset) {
			        if (toTransform.offset > transformBy.offset + transformBy.toRemove) {
			            // simple rebase
			            return Operation.create(
			                toTransform.offset - transformBy.toRemove + transformBy.toInsert.length,
			                toTransform.toRemove,
			                toTransform.toInsert
			            );
			        }
			        var newToRemove =
			            toTransform.toRemove - (transformBy.offset + transformBy.toRemove - toTransform.offset);
			        if (newToRemove < 0) { newToRemove = 0; }
			        if (newToRemove === 0 && toTransform.toInsert.length === 0) { return null; }
			        return Operation.create(
			            transformBy.offset + transformBy.toInsert.length,
			            newToRemove,
			            toTransform.toInsert
			        );
			    }
			    // they don't touch, yay
			    if (toTransform.offset + toTransform.toRemove < transformBy.offset) { return toTransform; }
			    // Truncate what will be deleted...
			    var _newToRemove = transformBy.offset - toTransform.offset;
			    if (_newToRemove === 0 && toTransform.toInsert.length === 0) { return null; }
			    return Operation.create(toTransform.offset, _newToRemove, toTransform.toInsert);
			};

			var transformOp = function (
			    toTransform /*:Operation_t*/,
			    transformBy /*:Operation_t*/)
			{
			    if (Common.PARANOIA) {
			        Operation.check(toTransform);
			        Operation.check(transformBy);
			    }
			    var result = transformOp0(toTransform, transformBy);
			    if (Common.PARANOIA && result) { Operation.check(result); }
			    return result;
			};

			module.exports = function (
			    opsToTransform /*:Array<Operation_t>*/,
			    opsTransformBy /*:Array<Operation_t>*/,
			    doc /*:string*/ ) /*:Array<Operation_t>*/
			{
			    var resultOfTransformBy = doc;
			    var i;
			    for (i = opsTransformBy.length - 1; i >= 0; i--) {
			        resultOfTransformBy = Operation.apply(opsTransformBy[i], resultOfTransformBy);
			    }
			    var out = [];
			    for (i = opsToTransform.length - 1; i >= 0; i--) {
			        var tti = opsToTransform[i];
			        for (var j = opsTransformBy.length - 1; j >= 0; j--) {
			            try {
			                tti = transformOp(tti, opsTransformBy[j]);
			            } catch (e) {
			                console.error("The pluggable transform function threw an error, " +
			                    "failing operational transformation");
			                console.error(e.stack);
			                return [];
			            }
			            if (!tti) {
			                break;
			            }
			        }
			        if (tti) {
			            if (Common.PARANOIA) { Operation.check(tti, resultOfTransformBy.length); }
			            out.unshift(tti);
			        }
			    }
			    return out;
			};

			},
			"transform/NaiveJSONTransformer.js": function(module, exports, require){

			var TextTransformer = require('./TextTransformer');
			//var ChainPad = require('../ChainPad');
			var Operation = require('../Operation');
			var Common = require('../Common');

			/*::
			import type { Operation_t } from '../Operation';
			*/

			module.exports = function (
			    opsToTransform /*:Array<Operation_t>*/,
			    opsTransformBy /*:Array<Operation_t>*/,
			    text /*:string*/ ) /*:Array<Operation_t>*/
			{
			    var DEBUG = Common.global.REALTIME_DEBUG = Common.global.REALTIME_DEBUG || {};

			    var resultOps, text2, text3;
			    try {
			        // text = O (mutual common ancestor)
			        // toTransform = A (your own operation)
			        // transformBy = B (the incoming operation)
			        // threeway merge (0, A, B)

			        resultOps = TextTransformer(opsToTransform, opsTransformBy, text);

			        text2 = Operation.applyMulti(opsTransformBy, text);

			        text3 = Operation.applyMulti(resultOps, text2);
			        try {
			            JSON.parse(text3);
			            return resultOps;
			        } catch (e) {
			            console.error(e);
			            DEBUG.ot_parseError = {
			                type: 'resultParseError',
			                resultOps: resultOps,

			                toTransform: opsToTransform,
			                transformBy: opsTransformBy,

			                text1: text,
			                text2: text2,
			                text3: text3,
			                error: e
			            };
			            console.log('Debugging info available at `window.REALTIME_DEBUG.ot_parseError`');
			        }
			    } catch (x) {
			        console.error(x);
			        DEBUG.ot_applyError = {
			            type: 'resultParseError',
			            resultOps: resultOps,

			            toTransform: opsToTransform,
			            transformBy: opsTransformBy,

			            text1: text,
			            text2: text2,
			            text3: text3,
			            error: x
			        };
			        console.log('Debugging info available at `window.REALTIME_DEBUG.ot_applyError`');
			    }

			    // return an empty patch in case we can't do anything else
			    return [];
			};

			},
			"transform/SmartJSONTransformer.js": function(module, exports, require){

			var Diff = require('../Diff');
			//var Patch = require('../Patch');
			var Operation = require('../Operation');
			var Common = require('../Common');
			var TextTransformer = require('./TextTransformer');
			//var Sha = require('../sha256');

			/*::
			import type { Operation_t } from '../Operation';
			*/

			var Sortify = Common.sortify;

			var isArray = function (obj) {
			    return Object.prototype.toString.call(obj)==='[object Array]';
			};

			/*  Arrays and nulls both register as 'object' when using native typeof
			    we need to distinguish them as their own types, so use this instead. */
			var type = function (dat) {
			    return dat === null?  'null': isArray(dat)?'array': typeof(dat);
			};

			var find = function (map, path) {
			    var l = path.length;
			    for (var i = 0; i < l; i++) {
			        if (typeof(map[path[i]]) === 'undefined') { return; }
			        map = map[path[i]];
			    }
			    return map;
			};

			var clone = function (val) {
			    return JSON.parse(JSON.stringify(val));
			};

			var deepEqual = function (A /*:any*/, B /*:any*/) {
			    var t_A = type(A);
			    var t_B = type(B);
			    if (t_A !== t_B) { return false; }
			    if (t_A === 'object') {
			        var k_A = Object.keys(A);
			        var k_B = Object.keys(B);
			        return k_A.length === k_B.length &&
			            !k_A.some(function (a) { return !deepEqual(A[a], B[a]); }) &&
			            !k_B.some(function (b) { return !(b in A); });
			    } else if (t_A === 'array') {
			        return A.length === B.length &&
			            !A.some(function (a, i) { return !deepEqual(a, B[i]); });
			    } else {
			        return A === B;
			    }
			};

			/*::
			export type SmartJSONTransformer_Replace_t = {
			    type: 'replace',
			    path: Array<string|number>,
			    value: any,
			    prev: any
			};
			export type SmartJSONTransformer_Splice_t = {
			    type: 'splice',
			    path: Array<string|number>,
			    value: any,
			    offset: number,
			    removals: number
			};
			export type SmartJSONTransformer_Remove_t = {
			    type: 'remove',
			    path: Array<string|number>,
			    value: any
			};
			export type SmartJSONTransformer_Operation_t =
			    SmartJSONTransformer_Replace_t | SmartJSONTransformer_Splice_t | SmartJSONTransformer_Remove_t;
			*/

			var operation = function (type, path, value, prev, other) /*:SmartJSONTransformer_Operation_t*/ {
			    if (type === 'replace') {
			        return ({
			            type: 'replace',
			            path: path,
			            value: value,
			            prev: prev,
			        } /*:SmartJSONTransformer_Replace_t*/);
			    } else if (type === 'splice') {
			        if (typeof(prev) !== 'number') { throw new Error(); }
			        if (typeof(other) !== 'number') { throw new Error(); }
			        return ({
			            type: 'splice',
			            path: path,
			            value: value,
			            offset: prev,
			            removals: other
			        } /*:SmartJSONTransformer_Splice_t*/);
			    } else if (type !== 'remove') { throw new Error('expected a removal'); }
			    // if it's not a replace or splice, it's a 'remove'
			    return ({
			        type: 'remove',
			        path: path,
			        value: value,
			    } /*:SmartJSONTransformer_Remove_t*/);
			};

			var replace = function (ops, path, to, from) {
			    ops.push(operation('replace', path, to, from));
			};

			var remove = function (ops, path, val) {
			    ops.push(operation('remove', path, val));
			};


			// HERE
			var splice = function (ops, path, value, offset, removals) {
			    ops.push(operation('splice', path, value, offset, removals));
			};

			/*
			    all of A's path is at the beginning of B
			    roughly:  B.indexOf(A) === 0
			*/
			var pathOverlaps = function (A /*:Array<string|number>*/, B /*:Array<string|number>*/) {
			    return !A.some(function (a, i) {
			        return a !== B[i];
			    });
			};

			// OT Case #1 replace->replace ✔
			// OT Case #2 replace->remove ✔
			// OT Case #3 replace->splice ✔
			// OT Case #4 remove->replace ✔
			// OT Case #5 remove->remove ✔
			// OT Case #6 remove->splice ✔
			// OT Case #7 splice->replace ✔
			// OT Case #8 splice->remove ✔
			// OT Case #9 splice->splice ✔
			var CASES = (function () {
			    var types = ['replace', 'remove', 'splice'];

			    var matrix = {};
			    var i = 1;

			    types.forEach(function (a) {
			        matrix[a] = {};
			        return types.forEach(function (b) { matrix[a][b] = i++; });
			    });
			    return matrix;
			}());

			// A and B are lists of operations which result from calling diff

			var resolve = function (A /*:any*/, B /*:any*/, arbiter /*:?function*/) {
			    if (!(type(A) === 'array' && type(B) === 'array')) {
			        throw new Error("[resolve] expected two arrays");
			    }

			    /* OVERVIEW
			        * B
			        *  1. filter removals at identical paths
			        *
			        */

			    B = B.filter(function (b) {
			            // if A removed part of the tree you were working on...
			            if (A.some(function (a) {
			                if (a.type === 'remove') {
			                    if (pathOverlaps(a.path, b.path)) {
			                        if (b.path.length - a.path.length > 1) { return true; }
			                    }
			                }
			            })) {
			                // this is weird... FIXME
			                return false;
			            }

			            /*  remove operations which would no longer make sense
			                for instance, if a replaces an array with a string,
			                that would invalidate a splice operation at that path */
			            if (b.type === 'splice' && A.some(function (a) {
			                if (a.type === 'splice' && pathOverlaps(a.path, b.path)) {
			                    if (a.path.length - b.path.length < 0) {
			                        if (!a.removals) { return; }

			                        var start = a.offset;
			                        var end = a.offset + a.removals;

			                        for (;start < end; start++) {
			                            if (start === b.path[a.path.length]) {
			                                /*
			                                if (typeof(arbiter) === 'function' &&
			                                    deepEqual(a.path, b.path) &&
			                                    a.value.length === 1 &&
			                                    b.value.length === 1 &&
			                                    typeof(a.value[0]) === 'string' &&
			                                    typeof(b.value[0]) === 'string') {
			                                    console.log('strings');

			                                    return arbiter(a, b, CASES.splice.splice);
			                                }
			                                */

			                                // b is a descendant of a removal
			                                return true;
			                            }
			                        }
			                    }
			                }
			            })) { return false; }

			            if (!A.some(function (a) {
			                return b.type === 'remove' && deepEqual(a.path, b.path);
			            })) { return true; }
			        })
			        .filter(function (b) {
			            // let A win conflicts over b if no arbiter is supplied here

			            // Arbiter is required here
			            return !A.some(function (a) {
			                if (b.type === 'replace' && a.type === 'replace') {
			                    // remove any operations which return true
			                    if (deepEqual(a.path, b.path)) {
			                        if (typeof(a.value) === 'string' && typeof(b.value) === 'string') {
			                            if (arbiter && a.prev === b.prev && a.value !== b.value) {
			                                return arbiter(a, b, CASES.replace.replace);
			                            }
			                            return true;
			                        }
			                        return true;
			                    }
			                }
			            });
			        })
			        .map(function (b) {
			            // if a splice in A modifies the path to b
			            // update b's path to reflect that

			            A.forEach(function (a) {
			                if (a.type === 'splice') {
			                    // TODO
			                    // what if a.path == b.path

			            // resolve insertion overlaps array.push conflicts
			            // iterate over A such that each overlapping splice
			            // adjusts the path/offset/removals of b

			                    if (deepEqual(a.path, b.path)) {
			                        if (b.type === 'splice') {
			                            // if b's offset is outside of a's range
			                            // decrease its offset by a delta length
			                            if (b.offset > (a.offset + b.removals)) {
			                                b.offset += a.value.length - a.removals;
			                                return;
			                            }

			                            if (b.offset < a.offset) {
			                            // shorten the list of removals to before a's offset
			                            // TODO this is probably wrong, but it's making tests pass...
			                                b.removals = Math.max(a.offset - b.offset, 0);
			                                return;
			                            }

			                            // otherwise, a and b have the same offset
			                            // substract a's removals from your own
			                            b.removals = Math.max(b.removals - (b.offset + a.removals - b.offset), 0);
			                            // and adjust your offset by the change in length introduced by a
			                            b.offset += (a.value.length - a.removals);
			                        }
			                        return;
			                    }

			                    if (pathOverlaps(a.path, b.path)) {
			                        // TODO validate that this isn't an off-by-one error
			                        var pos = a.path.length;
			                        if (typeof(b.path[pos]) === 'number' && a.offset <= b.path[pos]) { // FIXME a.value is undefined
			                            b.path[pos] += (a.value.length - a.removals);
			                        }
			                    }
			                }
			            });

			            return b;
			        });

			    return B;
			};

			// A, B, f, path, ops
			var objects = function (A, B, path, ops) {
			    var Akeys = Object.keys(A);
			    var Bkeys = Object.keys(B);

			    Bkeys.forEach(function (b) {
			        var t_b = type(B[b]);
			        var old = A[b];

			        var nextPath = path.concat(b);

			        if (Akeys.indexOf(b) === -1) {
			            // there was an insertion

			            // mind the fallthrough behaviour
			            if (t_b === 'undefined') {
			                throw new Error("undefined type has key. this shouldn't happen?");
			            }
			            if (old) { throw new Error("no such key existed in b, so 'old' should be falsey"); }
			            replace(ops, nextPath, B[b], old);
			            return;
			        }

			        // else the key already existed
			        var t_a = type(old);
			        if (t_a !== t_b) {
			            // its type changed!
			            console.log("type changed from [%s] to [%s]", t_a, t_b);
			            // type changes always mean a change happened
			            if (t_b === 'undefined') {
			                throw new Error("first pass should never reveal undefined keys");
			            }
			            replace(ops, nextPath, B[b], old);
			            return;
			        }

			        if (t_a === 'object') {
			            // it's an object
			            objects(A[b], B[b], nextPath, ops);
			        } else if (t_a === 'array') {
			            // it's an array
			            arrays(A[b], B[b], nextPath, ops);
			        } else if (A[b] !== B[b]) {
			            // it's not an array or object, so we can do === comparison
			            replace(ops, nextPath, B[b], old);
			        }
			    });
			    Akeys.forEach(function (a) {
			        // the key was deleted
			        if (Bkeys.indexOf(a) === -1 || type(B[a]) === 'undefined') {
			            remove(ops, path.concat(a), A[a]);
			        }
			    });
			};

			var arrayShallowEquality = function (A, B) {
			    if (A.length !== B.length) { return false; }
			    for (var i = 0; i < A.length; i++) {
			    if (type(A[i]) !== type(B[i])) { return false; }
			    }
			    return true;
			};

			// When an element in an array (number, string, bool) is changed, instead of a replace we
			// will do a splice(offset, [element], 1)
			var arrays = function (A_orig, B, path, ops) {
			    var A = A_orig.slice(0); // shallow clone

			    if (A.length === 0) {
			    // A is zero length, this is going to be easy...
			    splice(ops, path, B, 0, 0);

			    } else if (arrayShallowEquality(A, B)) {
			    // This is a relatively simple case, the elements in A and B are all of the same type and if
			    // that type happens to be a primitive type, they are also equal.
			    // This means no change will be needed at the level of this array, only it's children.
			    A.forEach(function (a, i) {
			        var b = B[i];
			        if (b === a) { return; }
			        var old = a;
			        var nextPath = path.concat(i);

			        var t_a = type(a);
			        switch (t_a) {
			        case 'undefined':
			            throw new Error('existing key had type `undefined`. this should never happen');
			        case 'object':
			            objects(a, b, nextPath, ops);
			            break;
			        case 'array':
			            arrays(a, b, nextPath, ops);
			            break;
			        default:
			        //console.log('replace: ' + t_a);
			            //splice(ops, path, [b], i, 1);
			            replace(ops, nextPath, b, old);
			        }
			    });
			    } else {
			    // Something was changed in the length of the array or one of the primitives so we're going
			    // to make an actual change to this array, not only it's children.
			    var commonStart = 0;
			    var commonEnd = 0;
			    while (commonStart < A.length && deepEqual(A[commonStart], B[commonStart])) { commonStart++; }
			    while (deepEqual(A[A.length - 1 - commonEnd], B[B.length - 1 - commonEnd]) &&
			            commonEnd + commonStart < A.length && commonEnd + commonStart < B.length)
			    {
			        commonEnd++;
			    }
			    var toRemove = A.length - commonStart - commonEnd;
			    var toInsert = [];
			    if (B.length !== commonStart + commonEnd) {
			        toInsert = B.slice(commonStart, B.length - commonEnd);
			    }
			    splice(ops, path, toInsert, commonStart, toRemove);
			    }
			};

			var diff = function (A, B) {
			    var ops = [];

			    var t_A = type(A);
			    var t_B = type(B);

			    if (t_A !== t_B) {
			        throw new Error("Can't merge two objects of differing types");
			    }

			    if (t_B === 'array') {
			        arrays(A, B, [], ops);
			    } else if (t_B === 'object') {
			        objects(A, B, [], ops);
			    } else {
			        throw new Error("unsupported datatype" + t_B);
			    }
			    return ops;
			};

			var applyOp = function (O, op /*:SmartJSONTransformer_Operation_t*/) {
			    var path;
			    var key;
			    var result;
			    switch (op.type) {
			        case "replace":
			            key = op.path[op.path.length -1];
			            path = op.path.slice(0, op.path.length - 1);

			            var parent = find(O, path);

			            if (!parent) {
			                throw new Error("cannot apply change to non-existent element");
			            }
			            parent[key] = op.value;
			            break;
			        case "splice":
			            var found = find(O, op.path);
			            if (!found) {
			                console.error("[applyOp] expected path [%s] to exist in object", op.path.join(','));
			                throw new Error("Path did not exist");
			            }

			            if (type(found) !== 'array') {
			                throw new Error("Can't splice non-array");
			            }

			            Array.prototype.splice.apply(found, [op.offset, op.removals].concat(op.value));
			            break;
			        case "remove":
			            key = op.path[op.path.length -1];
			            path = op.path.slice(0, op.path.length - 1);
			            result = find(O, path);
			            if (typeof(result) !== 'undefined') { delete result[key]; }
			            break;
			        default:
			            throw new Error('unsupported operation type');
			    }
			};

			var patch = function (O, ops) {
			    ops.forEach(function (op) {
			        applyOp(O, op);
			    });
			    return O;
			};


			/////

			// We mutate b in this function
			// Our operation is p_b and the other person's operation is p_a.
			// If we return true here, it means our operation will die off.
			var arbiter = function (p_a, p_b, c) {
			    if (p_a.prev !== p_b.prev) { throw new Error("Parent values don't match!"); }

			    if (c === CASES.splice.splice) {
			        // We and the other person are both pushing strings to an array so
			        // we'll just accept both of them into the array.
			        console.log(p_a);
			        console.log(p_b);
			        console.log('\n\n\n\n\n\n\n\n\n');
			        // TODO: do we really want to kill off our operation in this case ?
			        return true;
			    }
			    var o = p_a.prev;

			    var ops_a = Diff.diff(o, p_a.value);
			    var ops_b = Diff.diff(o, p_b.value);

			    /*  given the parent text, the op to transform, and the incoming op
			        return a transformed operation which takes the incoming
			        op into account */
			    var ops_x = TextTransformer(ops_b, ops_a, o);

			    /*  Apply the incoming operation to the parent text
			    */
			    var x2 = Operation.applyMulti(ops_a, o);

			    /*  Apply the transformed operation to the result of the incoming op
			    */
			    var x3 = Operation.applyMulti(ops_x, x2);

			    p_b.value = x3;
			};

			module.exports = function (
			    opsToTransform /*:Array<Operation_t>*/,
			    opsTransformBy /*:Array<Operation_t>*/,
			    s_orig /*:string*/ ) /*:Array<Operation_t>*/
			{
			    var o_orig = JSON.parse(s_orig);
			    var s_transformBy = Operation.applyMulti(opsTransformBy, s_orig);
			    var o_transformBy = JSON.parse(s_transformBy);
			    // try whole patch at a time, see how it goes...
			    var s_toTransform = Operation.applyMulti(opsToTransform, s_orig);
			    var o_toTransform = JSON.parse(s_toTransform);

			    try {
			        var diffTTF = diff(o_orig, o_toTransform);
			        var diffTFB = diff(o_orig, o_transformBy);
			        var newDiffTTF = resolve(diffTFB, diffTTF, arbiter);

			        // mutates orig
			        patch(o_orig, diffTFB);
			        patch(o_orig, newDiffTTF);

			        var result = Sortify(o_orig);
			        var ret = Diff.diff(s_transformBy, result);
			        return ret;

			    } catch (err) {
			        console.error(err); // FIXME Path did not exist...
			    }
			    return [];
			};


			module.exports._ = {
			    clone: clone,
			    pathOverlaps: pathOverlaps,
			    deepEqual: deepEqual,
			    diff: diff,
			    resolve: resolve,
			    patch: patch,
			    arbiter: arbiter,
			};

			}
			};
			r.m[1] = {
			"diff.js": function(module, exports, require){
			/**
			 * This library modifies the diff-patch-match library by Neil Fraser
			 * by removing the patch and match functionality and certain advanced
			 * options in the diff function. The original license is as follows:
			 *
			 * ===
			 *
			 * Diff Match and Patch
			 *
			 * Copyright 2006 Google Inc.
			 * http://code.google.com/p/google-diff-match-patch/
			 *
			 * Licensed under the Apache License, Version 2.0 (the "License");
			 * you may not use this file except in compliance with the License.
			 * You may obtain a copy of the License at
			 *
			 *   http://www.apache.org/licenses/LICENSE-2.0
			 *
			 * Unless required by applicable law or agreed to in writing, software
			 * distributed under the License is distributed on an "AS IS" BASIS,
			 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
			 * See the License for the specific language governing permissions and
			 * limitations under the License.
			 */


			/**
			 * The data structure representing a diff is an array of tuples:
			 * [[DIFF_DELETE, 'Hello'], [DIFF_INSERT, 'Goodbye'], [DIFF_EQUAL, ' world.']]
			 * which means: delete 'Hello', add 'Goodbye' and keep ' world.'
			 */
			var DIFF_DELETE = -1;
			var DIFF_INSERT = 1;
			var DIFF_EQUAL = 0;


			/**
			 * Find the differences between two texts.  Simplifies the problem by stripping
			 * any common prefix or suffix off the texts before diffing.
			 * @param {string} text1 Old string to be diffed.
			 * @param {string} text2 New string to be diffed.
			 * @param {Int|Object} [cursor_pos] Edit position in text1 or object with more info
			 * @return {Array} Array of diff tuples.
			 */
			function diff_main(text1, text2, cursor_pos, _fix_unicode) {
			  // Check for equality
			  if (text1 === text2) {
			    if (text1) {
			      return [[DIFF_EQUAL, text1]];
			    }
			    return [];
			  }

			  if (cursor_pos != null) {
			    var editdiff = find_cursor_edit_diff(text1, text2, cursor_pos);
			    if (editdiff) {
			      return editdiff;
			    }
			  }

			  // Trim off common prefix (speedup).
			  var commonlength = diff_commonPrefix(text1, text2);
			  var commonprefix = text1.substring(0, commonlength);
			  text1 = text1.substring(commonlength);
			  text2 = text2.substring(commonlength);

			  // Trim off common suffix (speedup).
			  commonlength = diff_commonSuffix(text1, text2);
			  var commonsuffix = text1.substring(text1.length - commonlength);
			  text1 = text1.substring(0, text1.length - commonlength);
			  text2 = text2.substring(0, text2.length - commonlength);

			  // Compute the diff on the middle block.
			  var diffs = diff_compute_(text1, text2);

			  // Restore the prefix and suffix.
			  if (commonprefix) {
			    diffs.unshift([DIFF_EQUAL, commonprefix]);
			  }
			  if (commonsuffix) {
			    diffs.push([DIFF_EQUAL, commonsuffix]);
			  }
			  diff_cleanupMerge(diffs, _fix_unicode);
			  return diffs;
			}

			/**
			 * Find the differences between two texts.  Assumes that the texts do not
			 * have any common prefix or suffix.
			 * @param {string} text1 Old string to be diffed.
			 * @param {string} text2 New string to be diffed.
			 * @return {Array} Array of diff tuples.
			 */
			function diff_compute_(text1, text2) {
			  var diffs;

			  if (!text1) {
			    // Just add some text (speedup).
			    return [[DIFF_INSERT, text2]];
			  }

			  if (!text2) {
			    // Just delete some text (speedup).
			    return [[DIFF_DELETE, text1]];
			  }

			  var longtext = text1.length > text2.length ? text1 : text2;
			  var shorttext = text1.length > text2.length ? text2 : text1;
			  var i = longtext.indexOf(shorttext);
			  if (i !== -1) {
			    // Shorter text is inside the longer text (speedup).
			    diffs = [
			      [DIFF_INSERT, longtext.substring(0, i)],
			      [DIFF_EQUAL, shorttext],
			      [DIFF_INSERT, longtext.substring(i + shorttext.length)]
			    ];
			    // Swap insertions for deletions if diff is reversed.
			    if (text1.length > text2.length) {
			      diffs[0][0] = diffs[2][0] = DIFF_DELETE;
			    }
			    return diffs;
			  }

			  if (shorttext.length === 1) {
			    // Single character string.
			    // After the previous speedup, the character can't be an equality.
			    return [[DIFF_DELETE, text1], [DIFF_INSERT, text2]];
			  }

			  // Check to see if the problem can be split in two.
			  var hm = diff_halfMatch_(text1, text2);
			  if (hm) {
			    // A half-match was found, sort out the return data.
			    var text1_a = hm[0];
			    var text1_b = hm[1];
			    var text2_a = hm[2];
			    var text2_b = hm[3];
			    var mid_common = hm[4];
			    // Send both pairs off for separate processing.
			    var diffs_a = diff_main(text1_a, text2_a);
			    var diffs_b = diff_main(text1_b, text2_b);
			    // Merge the results.
			    return diffs_a.concat([[DIFF_EQUAL, mid_common]], diffs_b);
			  }

			  return diff_bisect_(text1, text2);
			}

			/**
			 * Find the 'middle snake' of a diff, split the problem in two
			 * and return the recursively constructed diff.
			 * See Myers 1986 paper: An O(ND) Difference Algorithm and Its Variations.
			 * @param {string} text1 Old string to be diffed.
			 * @param {string} text2 New string to be diffed.
			 * @return {Array} Array of diff tuples.
			 * @private
			 */
			function diff_bisect_(text1, text2) {
			  // Cache the text lengths to prevent multiple calls.
			  var text1_length = text1.length;
			  var text2_length = text2.length;
			  var max_d = Math.ceil((text1_length + text2_length) / 2);
			  var v_offset = max_d;
			  var v_length = 2 * max_d;
			  var v1 = new Array(v_length);
			  var v2 = new Array(v_length);
			  // Setting all elements to -1 is faster in Chrome & Firefox than mixing
			  // integers and undefined.
			  for (var x = 0; x < v_length; x++) {
			    v1[x] = -1;
			    v2[x] = -1;
			  }
			  v1[v_offset + 1] = 0;
			  v2[v_offset + 1] = 0;
			  var delta = text1_length - text2_length;
			  // If the total number of characters is odd, then the front path will collide
			  // with the reverse path.
			  var front = (delta % 2 !== 0);
			  // Offsets for start and end of k loop.
			  // Prevents mapping of space beyond the grid.
			  var k1start = 0;
			  var k1end = 0;
			  var k2start = 0;
			  var k2end = 0;
			  for (var d = 0; d < max_d; d++) {
			    // Walk the front path one step.
			    for (var k1 = -d + k1start; k1 <= d - k1end; k1 += 2) {
			      var k1_offset = v_offset + k1;
			      var x1;
			      if (k1 === -d || (k1 !== d && v1[k1_offset - 1] < v1[k1_offset + 1])) {
			        x1 = v1[k1_offset + 1];
			      } else {
			        x1 = v1[k1_offset - 1] + 1;
			      }
			      var y1 = x1 - k1;
			      while (
			        x1 < text1_length && y1 < text2_length &&
			        text1.charAt(x1) === text2.charAt(y1)
			      ) {
			        x1++;
			        y1++;
			      }
			      v1[k1_offset] = x1;
			      if (x1 > text1_length) {
			        // Ran off the right of the graph.
			        k1end += 2;
			      } else if (y1 > text2_length) {
			        // Ran off the bottom of the graph.
			        k1start += 2;
			      } else if (front) {
			        var k2_offset = v_offset + delta - k1;
			        if (k2_offset >= 0 && k2_offset < v_length && v2[k2_offset] !== -1) {
			          // Mirror x2 onto top-left coordinate system.
			          var x2 = text1_length - v2[k2_offset];
			          if (x1 >= x2) {
			            // Overlap detected.
			            return diff_bisectSplit_(text1, text2, x1, y1);
			          }
			        }
			      }
			    }

			    // Walk the reverse path one step.
			    for (var k2 = -d + k2start; k2 <= d - k2end; k2 += 2) {
			      var k2_offset = v_offset + k2;
			      var x2;
			      if (k2 === -d || (k2 !== d && v2[k2_offset - 1] < v2[k2_offset + 1])) {
			        x2 = v2[k2_offset + 1];
			      } else {
			        x2 = v2[k2_offset - 1] + 1;
			      }
			      var y2 = x2 - k2;
			      while (
			        x2 < text1_length && y2 < text2_length &&
			        text1.charAt(text1_length - x2 - 1) === text2.charAt(text2_length - y2 - 1)
			      ) {
			        x2++;
			        y2++;
			      }
			      v2[k2_offset] = x2;
			      if (x2 > text1_length) {
			        // Ran off the left of the graph.
			        k2end += 2;
			      } else if (y2 > text2_length) {
			        // Ran off the top of the graph.
			        k2start += 2;
			      } else if (!front) {
			        var k1_offset = v_offset + delta - k2;
			        if (k1_offset >= 0 && k1_offset < v_length && v1[k1_offset] !== -1) {
			          var x1 = v1[k1_offset];
			          var y1 = v_offset + x1 - k1_offset;
			          // Mirror x2 onto top-left coordinate system.
			          x2 = text1_length - x2;
			          if (x1 >= x2) {
			            // Overlap detected.
			            return diff_bisectSplit_(text1, text2, x1, y1);
			          }
			        }
			      }
			    }
			  }
			  // Diff took too long and hit the deadline or
			  // number of diffs equals number of characters, no commonality at all.
			  return [[DIFF_DELETE, text1], [DIFF_INSERT, text2]];
			}

			/**
			 * Given the location of the 'middle snake', split the diff in two parts
			 * and recurse.
			 * @param {string} text1 Old string to be diffed.
			 * @param {string} text2 New string to be diffed.
			 * @param {number} x Index of split point in text1.
			 * @param {number} y Index of split point in text2.
			 * @return {Array} Array of diff tuples.
			 */
			function diff_bisectSplit_(text1, text2, x, y) {
			  var text1a = text1.substring(0, x);
			  var text2a = text2.substring(0, y);
			  var text1b = text1.substring(x);
			  var text2b = text2.substring(y);

			  // Compute both diffs serially.
			  var diffs = diff_main(text1a, text2a);
			  var diffsb = diff_main(text1b, text2b);

			  return diffs.concat(diffsb);
			}

			/**
			 * Determine the common prefix of two strings.
			 * @param {string} text1 First string.
			 * @param {string} text2 Second string.
			 * @return {number} The number of characters common to the start of each
			 *     string.
			 */
			function diff_commonPrefix(text1, text2) {
			  // Quick check for common null cases.
			  if (!text1 || !text2 || text1.charAt(0) !== text2.charAt(0)) {
			    return 0;
			  }
			  // Binary search.
			  // Performance analysis: http://neil.fraser.name/news/2007/10/09/
			  var pointermin = 0;
			  var pointermax = Math.min(text1.length, text2.length);
			  var pointermid = pointermax;
			  var pointerstart = 0;
			  while (pointermin < pointermid) {
			    if (
			      text1.substring(pointerstart, pointermid) ==
			      text2.substring(pointerstart, pointermid)
			    ) {
			      pointermin = pointermid;
			      pointerstart = pointermin;
			    } else {
			      pointermax = pointermid;
			    }
			    pointermid = Math.floor((pointermax - pointermin) / 2 + pointermin);
			  }

			  if (is_surrogate_pair_start(text1.charCodeAt(pointermid - 1))) {
			    pointermid--;
			  }

			  return pointermid;
			}

			/**
			 * Determine the common suffix of two strings.
			 * @param {string} text1 First string.
			 * @param {string} text2 Second string.
			 * @return {number} The number of characters common to the end of each string.
			 */
			function diff_commonSuffix(text1, text2) {
			  // Quick check for common null cases.
			  if (!text1 || !text2 || text1.slice(-1) !== text2.slice(-1)) {
			    return 0;
			  }
			  // Binary search.
			  // Performance analysis: http://neil.fraser.name/news/2007/10/09/
			  var pointermin = 0;
			  var pointermax = Math.min(text1.length, text2.length);
			  var pointermid = pointermax;
			  var pointerend = 0;
			  while (pointermin < pointermid) {
			    if (
			      text1.substring(text1.length - pointermid, text1.length - pointerend) ==
			      text2.substring(text2.length - pointermid, text2.length - pointerend)
			    ) {
			      pointermin = pointermid;
			      pointerend = pointermin;
			    } else {
			      pointermax = pointermid;
			    }
			    pointermid = Math.floor((pointermax - pointermin) / 2 + pointermin);
			  }

			  if (is_surrogate_pair_end(text1.charCodeAt(text1.length - pointermid))) {
			    pointermid--;
			  }

			  return pointermid;
			}

			/**
			 * Do the two texts share a substring which is at least half the length of the
			 * longer text?
			 * This speedup can produce non-minimal diffs.
			 * @param {string} text1 First string.
			 * @param {string} text2 Second string.
			 * @return {Array.<string>} Five element Array, containing the prefix of
			 *     text1, the suffix of text1, the prefix of text2, the suffix of
			 *     text2 and the common middle.  Or null if there was no match.
			 */
			function diff_halfMatch_(text1, text2) {
			  var longtext = text1.length > text2.length ? text1 : text2;
			  var shorttext = text1.length > text2.length ? text2 : text1;
			  if (longtext.length < 4 || shorttext.length * 2 < longtext.length) {
			    return null;  // Pointless.
			  }

			  /**
			   * Does a substring of shorttext exist within longtext such that the substring
			   * is at least half the length of longtext?
			   * Closure, but does not reference any external variables.
			   * @param {string} longtext Longer string.
			   * @param {string} shorttext Shorter string.
			   * @param {number} i Start index of quarter length substring within longtext.
			   * @return {Array.<string>} Five element Array, containing the prefix of
			   *     longtext, the suffix of longtext, the prefix of shorttext, the suffix
			   *     of shorttext and the common middle.  Or null if there was no match.
			   * @private
			   */
			  function diff_halfMatchI_(longtext, shorttext, i) {
			    // Start with a 1/4 length substring at position i as a seed.
			    var seed = longtext.substring(i, i + Math.floor(longtext.length / 4));
			    var j = -1;
			    var best_common = '';
			    var best_longtext_a, best_longtext_b, best_shorttext_a, best_shorttext_b;
			    while ((j = shorttext.indexOf(seed, j + 1)) !== -1) {
			      var prefixLength = diff_commonPrefix(
			        longtext.substring(i), shorttext.substring(j));
			      var suffixLength = diff_commonSuffix(
			        longtext.substring(0, i), shorttext.substring(0, j));
			      if (best_common.length < suffixLength + prefixLength) {
			        best_common = shorttext.substring(
			          j - suffixLength, j) + shorttext.substring(j, j + prefixLength);
			        best_longtext_a = longtext.substring(0, i - suffixLength);
			        best_longtext_b = longtext.substring(i + prefixLength);
			        best_shorttext_a = shorttext.substring(0, j - suffixLength);
			        best_shorttext_b = shorttext.substring(j + prefixLength);
			      }
			    }
			    if (best_common.length * 2 >= longtext.length) {
			      return [
			        best_longtext_a, best_longtext_b,
			        best_shorttext_a, best_shorttext_b, best_common
			      ];
			    } else {
			      return null;
			    }
			  }

			  // First check if the second quarter is the seed for a half-match.
			  var hm1 = diff_halfMatchI_(longtext, shorttext, Math.ceil(longtext.length / 4));
			  // Check again based on the third quarter.
			  var hm2 = diff_halfMatchI_(longtext, shorttext, Math.ceil(longtext.length / 2));
			  var hm;
			  if (!hm1 && !hm2) {
			    return null;
			  } else if (!hm2) {
			    hm = hm1;
			  } else if (!hm1) {
			    hm = hm2;
			  } else {
			    // Both matched.  Select the longest.
			    hm = hm1[4].length > hm2[4].length ? hm1 : hm2;
			  }

			  // A half-match was found, sort out the return data.
			  var text1_a, text1_b, text2_a, text2_b;
			  if (text1.length > text2.length) {
			    text1_a = hm[0];
			    text1_b = hm[1];
			    text2_a = hm[2];
			    text2_b = hm[3];
			  } else {
			    text2_a = hm[0];
			    text2_b = hm[1];
			    text1_a = hm[2];
			    text1_b = hm[3];
			  }
			  var mid_common = hm[4];
			  return [text1_a, text1_b, text2_a, text2_b, mid_common];
			}

			/**
			 * Reorder and merge like edit sections.  Merge equalities.
			 * Any edit section can move as long as it doesn't cross an equality.
			 * @param {Array} diffs Array of diff tuples.
			 * @param {boolean} fix_unicode Whether to normalize to a unicode-correct diff
			 */
			function diff_cleanupMerge(diffs, fix_unicode) {
			  diffs.push([DIFF_EQUAL, '']);  // Add a dummy entry at the end.
			  var pointer = 0;
			  var count_delete = 0;
			  var count_insert = 0;
			  var text_delete = '';
			  var text_insert = '';
			  var commonlength;
			  while (pointer < diffs.length) {
			    if (pointer < diffs.length - 1 && !diffs[pointer][1]) {
			      diffs.splice(pointer, 1);
			      continue;
			    }
			    switch (diffs[pointer][0]) {
			      case DIFF_INSERT:

			        count_insert++;
			        text_insert += diffs[pointer][1];
			        pointer++;
			        break;
			      case DIFF_DELETE:
			        count_delete++;
			        text_delete += diffs[pointer][1];
			        pointer++;
			        break;
			      case DIFF_EQUAL:
			        var previous_equality = pointer - count_insert - count_delete - 1;
			        if (fix_unicode) {
			          // prevent splitting of unicode surrogate pairs.  when fix_unicode is true,
			          // we assume that the old and new text in the diff are complete and correct
			          // unicode-encoded JS strings, but the tuple boundaries may fall between
			          // surrogate pairs.  we fix this by shaving off stray surrogates from the end
			          // of the previous equality and the beginning of this equality.  this may create
			          // empty equalities or a common prefix or suffix.  for example, if AB and AC are
			          // emojis, `[[0, 'A'], [-1, 'BA'], [0, 'C']]` would turn into deleting 'ABAC' and
			          // inserting 'AC', and then the common suffix 'AC' will be eliminated.  in this
			          // particular case, both equalities go away, we absorb any previous inequalities,
			          // and we keep scanning for the next equality before rewriting the tuples.
			          if (previous_equality >= 0 && ends_with_pair_start(diffs[previous_equality][1])) {
			            var stray = diffs[previous_equality][1].slice(-1);
			            diffs[previous_equality][1] = diffs[previous_equality][1].slice(0, -1);
			            text_delete = stray + text_delete;
			            text_insert = stray + text_insert;
			            if (!diffs[previous_equality][1]) {
			              // emptied out previous equality, so delete it and include previous delete/insert
			              diffs.splice(previous_equality, 1);
			              pointer--;
			              var k = previous_equality - 1;
			              if (diffs[k] && diffs[k][0] === DIFF_INSERT) {
			                count_insert++;
			                text_insert = diffs[k][1] + text_insert;
			                k--;
			              }
			              if (diffs[k] && diffs[k][0] === DIFF_DELETE) {
			                count_delete++;
			                text_delete = diffs[k][1] + text_delete;
			                k--;
			              }
			              previous_equality = k;
			            }
			          }
			          if (starts_with_pair_end(diffs[pointer][1])) {
			            var stray = diffs[pointer][1].charAt(0);
			            diffs[pointer][1] = diffs[pointer][1].slice(1);
			            text_delete += stray;
			            text_insert += stray;
			          }
			        }
			        if (pointer < diffs.length - 1 && !diffs[pointer][1]) {
			          // for empty equality not at end, wait for next equality
			          diffs.splice(pointer, 1);
			          break;
			        }
			        if (text_delete.length > 0 || text_insert.length > 0) {
			          // note that diff_commonPrefix and diff_commonSuffix are unicode-aware
			          if (text_delete.length > 0 && text_insert.length > 0) {
			            // Factor out any common prefixes.
			            commonlength = diff_commonPrefix(text_insert, text_delete);
			            if (commonlength !== 0) {
			              if (previous_equality >= 0) {
			                diffs[previous_equality][1] += text_insert.substring(0, commonlength);
			              } else {
			                diffs.splice(0, 0, [DIFF_EQUAL, text_insert.substring(0, commonlength)]);
			                pointer++;
			              }
			              text_insert = text_insert.substring(commonlength);
			              text_delete = text_delete.substring(commonlength);
			            }
			            // Factor out any common suffixes.
			            commonlength = diff_commonSuffix(text_insert, text_delete);
			            if (commonlength !== 0) {
			              diffs[pointer][1] =
			                text_insert.substring(text_insert.length - commonlength) + diffs[pointer][1];
			              text_insert = text_insert.substring(0, text_insert.length - commonlength);
			              text_delete = text_delete.substring(0, text_delete.length - commonlength);
			            }
			          }
			          // Delete the offending records and add the merged ones.
			          var n = count_insert + count_delete;
			          if (text_delete.length === 0 && text_insert.length === 0) {
			            diffs.splice(pointer - n, n);
			            pointer = pointer - n;
			          } else if (text_delete.length === 0) {
			            diffs.splice(pointer - n, n, [DIFF_INSERT, text_insert]);
			            pointer = pointer - n + 1;
			          } else if (text_insert.length === 0) {
			            diffs.splice(pointer - n, n, [DIFF_DELETE, text_delete]);
			            pointer = pointer - n + 1;
			          } else {
			            diffs.splice(pointer - n, n, [DIFF_DELETE, text_delete], [DIFF_INSERT, text_insert]);
			            pointer = pointer - n + 2;
			          }
			        }
			        if (pointer !== 0 && diffs[pointer - 1][0] === DIFF_EQUAL) {
			          // Merge this equality with the previous one.
			          diffs[pointer - 1][1] += diffs[pointer][1];
			          diffs.splice(pointer, 1);
			        } else {
			          pointer++;
			        }
			        count_insert = 0;
			        count_delete = 0;
			        text_delete = '';
			        text_insert = '';
			        break;
			    }
			  }
			  if (diffs[diffs.length - 1][1] === '') {
			    diffs.pop();  // Remove the dummy entry at the end.
			  }

			  // Second pass: look for single edits surrounded on both sides by equalities
			  // which can be shifted sideways to eliminate an equality.
			  // e.g: A<ins>BA</ins>C -> <ins>AB</ins>AC
			  var changes = false;
			  pointer = 1;
			  // Intentionally ignore the first and last element (don't need checking).
			  while (pointer < diffs.length - 1) {
			    if (diffs[pointer - 1][0] === DIFF_EQUAL &&
			      diffs[pointer + 1][0] === DIFF_EQUAL) {
			      // This is a single edit surrounded by equalities.
			      if (diffs[pointer][1].substring(diffs[pointer][1].length -
			        diffs[pointer - 1][1].length) === diffs[pointer - 1][1]) {
			        // Shift the edit over the previous equality.
			        diffs[pointer][1] = diffs[pointer - 1][1] +
			          diffs[pointer][1].substring(0, diffs[pointer][1].length -
			            diffs[pointer - 1][1].length);
			        diffs[pointer + 1][1] = diffs[pointer - 1][1] + diffs[pointer + 1][1];
			        diffs.splice(pointer - 1, 1);
			        changes = true;
			      } else if (diffs[pointer][1].substring(0, diffs[pointer + 1][1].length) ==
			        diffs[pointer + 1][1]) {
			        // Shift the edit over the next equality.
			        diffs[pointer - 1][1] += diffs[pointer + 1][1];
			        diffs[pointer][1] =
			          diffs[pointer][1].substring(diffs[pointer + 1][1].length) +
			          diffs[pointer + 1][1];
			        diffs.splice(pointer + 1, 1);
			        changes = true;
			      }
			    }
			    pointer++;
			  }
			  // If shifts were made, the diff needs reordering and another shift sweep.
			  if (changes) {
			    diff_cleanupMerge(diffs, fix_unicode);
			  }
			}
			function is_surrogate_pair_start(charCode) {
			  return charCode >= 0xD800 && charCode <= 0xDBFF;
			}

			function is_surrogate_pair_end(charCode) {
			  return charCode >= 0xDC00 && charCode <= 0xDFFF;
			}

			function starts_with_pair_end(str) {
			  return is_surrogate_pair_end(str.charCodeAt(0));
			}

			function ends_with_pair_start(str) {
			  return is_surrogate_pair_start(str.charCodeAt(str.length - 1));
			}

			function remove_empty_tuples(tuples) {
			  var ret = [];
			  for (var i = 0; i < tuples.length; i++) {
			    if (tuples[i][1].length > 0) {
			      ret.push(tuples[i]);
			    }
			  }
			  return ret;
			}

			function make_edit_splice(before, oldMiddle, newMiddle, after) {
			  if (ends_with_pair_start(before) || starts_with_pair_end(after)) {
			    return null;
			  }
			  return remove_empty_tuples([
			    [DIFF_EQUAL, before],
			    [DIFF_DELETE, oldMiddle],
			    [DIFF_INSERT, newMiddle],
			    [DIFF_EQUAL, after]
			  ]);
			}

			function find_cursor_edit_diff(oldText, newText, cursor_pos) {
			  // note: this runs after equality check has ruled out exact equality
			  var oldRange = typeof cursor_pos === 'number' ?
			    { index: cursor_pos, length: 0 } : cursor_pos.oldRange;
			  var newRange = typeof cursor_pos === 'number' ?
			    null : cursor_pos.newRange;
			  // take into account the old and new selection to generate the best diff
			  // possible for a text edit.  for example, a text change from "xxx" to "xx"
			  // could be a delete or forwards-delete of any one of the x's, or the
			  // result of selecting two of the x's and typing "x".
			  var oldLength = oldText.length;
			  var newLength = newText.length;
			  if (oldRange.length === 0 && (newRange === null || newRange.length === 0)) {
			    // see if we have an insert or delete before or after cursor
			    var oldCursor = oldRange.index;
			    var oldBefore = oldText.slice(0, oldCursor);
			    var oldAfter = oldText.slice(oldCursor);
			    var maybeNewCursor = newRange ? newRange.index : null;
			    editBefore: {
			      // is this an insert or delete right before oldCursor?
			      var newCursor = oldCursor + newLength - oldLength;
			      if (maybeNewCursor !== null && maybeNewCursor !== newCursor) {
			        break editBefore;
			      }
			      if (newCursor < 0 || newCursor > newLength) {
			        break editBefore;
			      }
			      var newBefore = newText.slice(0, newCursor);
			      var newAfter = newText.slice(newCursor);
			      if (newAfter !== oldAfter) {
			        break editBefore;
			      }
			      var prefixLength = Math.min(oldCursor, newCursor);
			      var oldPrefix = oldBefore.slice(0, prefixLength);
			      var newPrefix = newBefore.slice(0, prefixLength);
			      if (oldPrefix !== newPrefix) {
			        break editBefore;
			      }
			      var oldMiddle = oldBefore.slice(prefixLength);
			      var newMiddle = newBefore.slice(prefixLength);
			      return make_edit_splice(oldPrefix, oldMiddle, newMiddle, oldAfter);
			    }
			    editAfter: {
			      // is this an insert or delete right after oldCursor?
			      if (maybeNewCursor !== null && maybeNewCursor !== oldCursor) {
			        break editAfter;
			      }
			      var cursor = oldCursor;
			      var newBefore = newText.slice(0, cursor);
			      var newAfter = newText.slice(cursor);
			      if (newBefore !== oldBefore) {
			        break editAfter;
			      }
			      var suffixLength = Math.min(oldLength - cursor, newLength - cursor);
			      var oldSuffix = oldAfter.slice(oldAfter.length - suffixLength);
			      var newSuffix = newAfter.slice(newAfter.length - suffixLength);
			      if (oldSuffix !== newSuffix) {
			        break editAfter;
			      }
			      var oldMiddle = oldAfter.slice(0, oldAfter.length - suffixLength);
			      var newMiddle = newAfter.slice(0, newAfter.length - suffixLength);
			      return make_edit_splice(oldBefore, oldMiddle, newMiddle, oldSuffix);
			    }
			  }
			  if (oldRange.length > 0 && newRange && newRange.length === 0) {
			    replaceRange: {
			      // see if diff could be a splice of the old selection range
			      var oldPrefix = oldText.slice(0, oldRange.index);
			      var oldSuffix = oldText.slice(oldRange.index + oldRange.length);
			      var prefixLength = oldPrefix.length;
			      var suffixLength = oldSuffix.length;
			      if (newLength < prefixLength + suffixLength) {
			        break replaceRange;
			      }
			      var newPrefix = newText.slice(0, prefixLength);
			      var newSuffix = newText.slice(newLength - suffixLength);
			      if (oldPrefix !== newPrefix || oldSuffix !== newSuffix) {
			        break replaceRange;
			      }
			      var oldMiddle = oldText.slice(prefixLength, oldLength - suffixLength);
			      var newMiddle = newText.slice(prefixLength, newLength - suffixLength);
			      return make_edit_splice(oldPrefix, oldMiddle, newMiddle, oldSuffix);
			    }
			  }

			  return null;
			}

			function diff(text1, text2, cursor_pos) {
			  // only pass fix_unicode=true at the top level, not when diff_main is
			  // recursively invoked
			  return diff_main(text1, text2, cursor_pos, true);
			}

			diff.INSERT = DIFF_INSERT;
			diff.DELETE = DIFF_DELETE;
			diff.EQUAL = DIFF_EQUAL;

			module.exports = diff;

			}
			};
			function umd(n,f){(module.exports=n);var e;"undefined"!=typeof window?e=window:"undefined"!=typeof commonjsGlobal?e=commonjsGlobal:"undefined"!=typeof self&&(e=self),e[f]=n;}umd(r("ChainPad.js"), "ChainPad");}());
		} (chainpad_dist));
		return chainpad_dist.exports;
	}

	var chainpad_distExports = requireChainpad_dist();
	var ChainPad = /*@__PURE__*/getDefaultExportFromCjs(chainpad_distExports);

	var crypto = {exports: {}};

	var hasRequiredCrypto;

	function requireCrypto () {
		if (hasRequiredCrypto) return crypto.exports;
		hasRequiredCrypto = 1;
		(function (module) {
			(function () {
			var factory = function (Nacl, NaclUtil) {
			    var Crypto = {
			        Nacl: Nacl
			    };

			    var encodeBase64 = NaclUtil.encodeBase64;
			    var decodeBase64 = str => {
			        let i;
			        if (i = str.length % 4) { str += '='.repeat(4-i); }
			        return NaclUtil.decodeBase64(str);
			    };
			    var decodeUTF8 = NaclUtil.decodeUTF8;
			    var encodeUTF8 = NaclUtil.encodeUTF8;

			    var encodeHex = function (bytes) {
			        var hexString = '';
			        for (var i = 0; i < bytes.length; i++) {
			            if (bytes[i] < 16) { hexString += '0'; }
			            hexString += bytes[i].toString(16);
			        }
			        return hexString;
			    };
			/*
			    var decodeHex = function (hexString) {
			        var bytes = new Uint8Array(Math.ceil(hexString.length / 2));
			        for (var i = 0; i < bytes.length; i++) {
			            bytes[i] = parseInt(hexString.substr(i * 2, 2), 16);
			        }
			        return bytes;
			    };
			*/

			    var encryptStr = function (str, key) {
			        var array = decodeUTF8(str);
			        var nonce = Nacl.randomBytes(24);
			        var packed = Nacl.secretbox(array, nonce, key);
			        if (!packed) { throw new Error(); }
			        return encodeBase64(nonce) + "|" + encodeBase64(packed);
			    };

			    var decryptStr = function (str, key) {
			        var arr = str.split('|');
			        if (arr.length !== 2) { throw new Error(); }
			        var nonce = decodeBase64(arr[0]);
			        var packed = decodeBase64(arr[1]);
			        var unpacked = Nacl.secretbox.open(packed, nonce, key);
			        if (!unpacked) { throw new Error(); }
			        return encodeUTF8(unpacked);
			    };

			    var encrypt = Crypto.encrypt = function (msg, key) {
			        return encryptStr(msg, key);
			    };

			    var decrypt = Crypto.decrypt = function (msg, key) {
			        return decryptStr(msg, key);
			    };

			    var parseKey = Crypto.parseKey = function (str) {
			        try {
			            var array = decodeBase64(str);
			            var hash = Nacl.hash(array);
			            var lk = hash.subarray(32);
			            return {
			                lookupKey: lk,
			                cryptKey: hash.subarray(0,32),
			                channel: encodeBase64(lk).substring(0,10)
			            };
			        } catch (err) {
			            console.error('[chainpad-crypto.parseKey] invalid string supplied');
			            throw err;
			        }
			    };

			    var rand64 = Crypto.rand64 = function (bytes) {
			        return encodeBase64(Nacl.randomBytes(bytes));
			    };

			    Crypto.genKey = function () {
			        return rand64(18);
			    };

			    var b64Encode = function (bytes) {
			        return encodeBase64(bytes).replace(/\//g, '-').replace(/=+$/g, '');
			    };

			    var b64Decode = function (str) {
			        return decodeBase64(str.replace(/\-/g, '/'));
			    };

			    Crypto.b64RemoveSlashes = function (str) {
			        return str.replace(/\//g, '-');
			    };

			    Crypto.b64AddSlashes = function (str) {
			        return str.replace(/\-/g, '/');
			    };

			    /*

			* several modes of operation:
			  * if input is not an object, use some prehistoric code
			  * otherwise
			    * get the encryption key
			    * get the signing key, if available
			    * MAYBE get a validateKey
			  * return a pair of functions: {encrypt, decrypt} which "Do The Right Thing"
			    * encrypt is not necessarily provided, depending on the parameters with which the encryptor was initialized
			    */
			    Crypto.createEncryptor = function (input) {
			        var key;
			        if (typeof input === 'object') {
			            var out = {};
			            key = input.cryptKey;
			            if (!key) { throw new Error("NO_DECRYPTION_KEY_PROVIDED"); }

			            if (input.signKey) {
			                var signKey = decodeBase64(input.signKey);
			                out.encrypt = function (msg) {
			                    return encodeBase64(Nacl.sign(decodeUTF8(encrypt(msg, key)), signKey));
			                };
			            }

			            out.decrypt = function (msg, validateKey, skipCheck) {
			                if (!validateKey && !skipCheck) {
			                    throw new Error("UNSUPPORTED_DECRYPTION_CONFIGURATION");
			                    //return decrypt(msg, key);
			                }

			                if (validateKey === true && !skipCheck) {
			                    console.error("UNEXPECTED_CONFIGURATION");
			                }

			                // .subarray(64) remove the signature since it's taking lots of time and it's already checked server-side.
			                // We only need to check when the message is not coming from history keeper
			                var validated = (skipCheck || typeof validateKey !== "string")
			                                    ? decodeBase64(msg).subarray(64)
			                                    : Nacl.sign.open(decodeBase64(msg), decodeBase64(validateKey));
			                if (!validated) { return; }
			                return decrypt(encodeUTF8(validated), key);
			            };
			            return out;
			        }
			        key = parseKey(input).cryptKey;
			        return {
			            encrypt: function (msg) {
			                return encrypt(msg, key);
			            },
			            decrypt: function (msg) {
			                return decrypt(msg, key);
			            }
			        };
			    };

			    Crypto.createEditCryptor = function (keyStr, seed) {
			        try {
			            if (!keyStr) {
			                if (seed && seed.length !== 18) {
			                    throw new Error('expected supplied seed to have length of 18');
			                }
			                else if (!seed) { seed = Nacl.randomBytes(18); }
			                keyStr = encodeBase64(seed);
			            }
			            var hash = Nacl.hash(decodeBase64(keyStr));
			            var signKp = Nacl.sign.keyPair.fromSeed(hash.subarray(0, 32));
			            var cryptKey = hash.subarray(32, 64);
			            return {
			                editKeyStr: keyStr,
			                signKey: encodeBase64(signKp.secretKey),
			                validateKey: encodeBase64(signKp.publicKey),
			                cryptKey: cryptKey,
			                viewKeyStr: b64Encode(cryptKey)
			            };
			        } catch (err) {
			            console.error('[chainpad-crypto.createEditCryptor] invalid string supplied');
			            throw err;
			        }
			    };
			    Crypto.createViewCryptor = function (cryptKeyStr) {
			        try {
			            if (!cryptKeyStr) {
			                throw new Error("Cannot open a new pad in read-only mode!");
			            }
			            return {
			                cryptKey: decodeBase64(cryptKeyStr),
			                viewKeyStr: cryptKeyStr
			            };
			        } catch (err) {
			            console.error('[chainpad-crypto.createViewCryptor] invalid string supplied');
			            throw err;
			        }
			    };

			    var createViewCryptor2 = Crypto.createViewCryptor2 = function (viewKeyStr, password) {
			        try {
			            if (!viewKeyStr) {
			                throw new Error("Cannot open a new pad in read-only mode!");
			            }
			            var seed = b64Decode(viewKeyStr);
			            var superSeed = seed;
			            if (password) {
			                var pwKey = decodeUTF8(password);
			                superSeed = new Uint8Array(seed.length + pwKey.length);
			                superSeed.set(pwKey);
			                superSeed.set(seed, pwKey.length);
			            }
			            var hash = Nacl.hash(superSeed);
			            var chanId = hash.subarray(0,16);
			            var cryptKey = hash.subarray(16, 48);

			            // Under certain circumstances we want people who have view access to also have
			            // a signing capability. This is the case of forms where participants can't
			            // edit the schema (chainpad) but can push messages via another channel and need to sign
			            // them.
			            // This secondary signing key should be derivable from the classic view seed and
			            // we can always build a version 1 hash that doesn't contain this informaton.
			            var signKp2 = Nacl.sign.keyPair.fromSeed(hash.subarray(32, 64));

			            return {
			                viewKeyStr: viewKeyStr,
			                cryptKey: cryptKey,
			                chanId: b64Encode(chanId),
			                secondarySignKey: encodeBase64(signKp2.secretKey),
			                secondaryValidateKey: encodeBase64(signKp2.publicKey),
			            };
			        } catch (err) {
			            console.error('[chainpad-crypto.createViewCryptor2] invalid string supplied');
			            throw err;
			        }
			    };
			    Crypto.createEditCryptor2 = function (keyStr, seed, password) {
			        try {
			            if (!keyStr) {
			                if (seed && seed.length !== 18) {
			                    throw new Error('expected supplied seed to have length of 18');
			                }
			                else if (!seed) { seed = Nacl.randomBytes(18); }
			                keyStr = b64Encode(seed);
			            }
			            if (!seed) {
			                seed = b64Decode(keyStr);
			            }
			            var superSeed = seed;
			            if (password) {
			                var pwKey = decodeUTF8(password);
			                superSeed = new Uint8Array(seed.length + pwKey.length);
			                superSeed.set(pwKey);
			                superSeed.set(seed, pwKey.length);
			            }
			            var hash = Nacl.hash(superSeed);
			            var signKp = Nacl.sign.keyPair.fromSeed(hash.subarray(0, 32));
			            // under certain circumstances we want people who have edit access to also have
			            // a secondary capability conferred by a symmetric key.
			            // This secondary key should be derivable from the classic view hash,
			            // but also delegated individually without leaking any information about the editing secrets
			            // hashing the secretKey component of the signing keypair accomplishes this
			            var secondary = Nacl.hash(signKp.secretKey).subarray(0, Nacl.secretbox.keyLength);

			            var seed2 = hash.subarray(32, 64);
			            var viewKeyStr = b64Encode(seed2);
			            var viewCryptor = createViewCryptor2(viewKeyStr, password);
			            return {
			                editKeyStr: keyStr,
			                viewKeyStr: viewKeyStr,
			                signKey: encodeBase64(signKp.secretKey),
			                validateKey: encodeBase64(signKp.publicKey),
			                cryptKey: viewCryptor.cryptKey,
			                secondaryKey: encodeBase64(secondary),
			                chanId: viewCryptor.chanId,
			                secondarySignKey: viewCryptor.secondarySignKey,
			                secondaryValidateKey: viewCryptor.secondaryValidateKey
			            };
			        } catch (err) {
			            console.error('[chainpad-crypto.createEditCryptor2] invalid string supplied');
			            throw err;
			        }
			    };

			    Crypto.createFileCryptor2 = function (keyStr, password) {
			        try {
			            var seed;
			            if (!keyStr) {
			                seed = Nacl.randomBytes(18);
			                keyStr = b64Encode(seed);
			            }
			            if (!seed) {
			                seed = b64Decode(keyStr);
			            }
			            var superSeed = seed;
			            if (password) {
			                var pwKey = decodeUTF8(password);
			                superSeed = new Uint8Array(seed.length + pwKey.length);
			                superSeed.set(pwKey);
			                superSeed.set(seed, pwKey.length);
			            }
			            var hash = Nacl.hash(superSeed);
			            var chanId = hash.subarray(0,24);
			            var cryptKey = hash.subarray(24, 56);
			            return {
			                fileKeyStr: keyStr,
			                cryptKey: cryptKey,
			                chanId: b64Encode(chanId)
			            };
			        } catch (err) {
			            console.error('[chainpad-crypto.createFileCryptor2] invalid string supplied');
			            throw err;
			        }
			    };

			    /*  Symmetric encryption used in CryptPad's one-to-one chat system
			    */
			    var Curve = Crypto.Curve = {};

			    var u8_concat = function (A) {
			        // expect a list of uint8Arrays
			        var length = 0;
			        A.forEach(function (a) { length += a.length; });
			        var total = new Uint8Array(length);

			        var offset = 0;
			        A.forEach(function (a) {
			            total.set(a, offset);
			            offset += a.length;
			        });
			        return total;
			    };

			    Curve.encrypt = function (message, secret) {
			        var buffer = decodeUTF8(message);
			        var nonce = Nacl.randomBytes(24);
			        var box = Nacl.box.after(buffer, nonce, secret);
			        return encodeBase64(nonce) + '|' + encodeBase64(box);
			    };

			    Curve.decrypt = function (packed, secret) {
			        var unpacked = packed.split('|');
			        var nonce = decodeBase64(unpacked[0]);
			        var box = decodeBase64(unpacked[1]);
			        var message = Nacl.box.open.after(box, nonce, secret);
			        if (!message) { return null; }
			        return encodeUTF8(message);
			    };

			    Curve.signAndEncrypt = function (msg, cryptKey, signKey) {
			        var packed = Curve.encrypt(msg, cryptKey);
			        return encodeBase64(Nacl.sign(decodeUTF8(packed), signKey));
			    };

			    Curve.openSigned = function (msg, cryptKey /*, validateKey STUBBED*/) {
			        var content = decodeBase64(msg).subarray(64);
			        return Curve.decrypt(encodeUTF8(content), cryptKey);
			    };

			    Curve.deriveKeys = function (theirs, mine) {
			        try {
			            var pub = decodeBase64(theirs);
			            var secret = decodeBase64(mine);

			            var sharedSecret = Nacl.box.before(pub, secret);
			            var salt = decodeUTF8('CryptPad.signingKeyGenerationSalt');

			            // 64 uint8s
			            var hash = Nacl.hash(u8_concat([salt, sharedSecret]));
			            var signKp = Nacl.sign.keyPair.fromSeed(hash.subarray(0, 32));
			            var cryptKey = hash.subarray(32, 64);

			            return {
			                cryptKey: encodeBase64(cryptKey),
			                signKey: encodeBase64(signKp.secretKey),
			                validateKey: encodeBase64(signKp.publicKey)
			            };
			        } catch (e) {
			            console.error('invalid keys or other problem deriving keys');
			            console.error(e);
			            return null;
			        }
			    };

			    Curve.createEncryptor = function (keys) {
			        if (!keys || typeof(keys) !== 'object') {
			            return void console.error("invalid input for createEncryptor");
			        }

			        var cryptKey = decodeBase64(keys.cryptKey);
			        var signKey = decodeBase64(keys.signKey);
			        var validateKey = decodeBase64(keys.validateKey);

			        return {
			            encrypt: function (msg) {
			                return Curve.signAndEncrypt(msg, cryptKey, signKey);
			            },
			            decrypt: function (packed) {
			                return Curve.openSigned(packed, cryptKey, validateKey);
			            }
			        };
			    };

			/*  Mailbox encryption

			Assuming an API for appending messages to a public append-only log...
			Define an encryption scheme which:
			1. protects the plaintexts of appended messages from all but their authors and the holder of an asymmetric keypair
			2. optionally proves authorship of the message to the recipient
			3. guarantees unlinkability of appended ciphertexts in the absence of the private key

			Accomplish this by:
			1. encrypting a message with the recipient's public key and your own private key
			2. encrypting the resulting ciphertext with an ephemeral key

			Use-cases...
			1. leave a message for a friend
			2. publish a post to a private mailing list
			3. submit private data to a public form
			4. cast an authenticated vote in public
			5. use the public log as a mixnet, leaving messages for undisclosed recipients

			*/

			    var u8_slice = function (A, start, end) {
			        return new Uint8Array(Array.prototype.slice.call(A, start, end));
			    };

			    var Mailbox = Crypto.Mailbox = {};

			    // throws on encryption errors
			    var asymmetric_encrypt = /* Mailbox.asymmetric_encrypt = */ function (u8_plain, keys) {
			        // generate a random nonce
			        var u8_nonce = Nacl.randomBytes(Nacl.box.nonceLength);

			        // basic asymmetric encryption using named parameters to avoid misuse
			        var u8_cipher = Nacl.box(
			            u8_plain,
			            u8_nonce,
			            keys.their_public,
			            keys.my_private
			        );

			        /*  bundle the necessary paramaters into a single Uint8Array.
			            order the nonce first in case we ever want to refer use the first
			            n bytes of a ciphertext to identify messages.  */
			        var u8_bundle = u8_concat([
			            u8_nonce, // 24 uint8s
			            keys.my_public, // 32 uint8s
			            u8_cipher, // arbitrary length
			        ]);

			        return u8_bundle;
			    };

			    // INTERNAL USE ONLY
			    // throws on decryption errors
			    var asymmetric_decrypt = /* Crypto.asymmetric_decrypt = */ function (u8_bundle, keys) {
			        // parse out the nonce
			        var u8_nonce = u8_slice(u8_bundle, 0, Nacl.box.nonceLength);

			        // parse out the sender's public key
			        var u8_sender_public = u8_slice(
			            u8_bundle,
			            Nacl.box.nonceLength,
			            Nacl.box.nonceLength + Nacl.box.publicKeyLength
			        );

			        // take the remaining ciphertext
			        var u8_cipher = u8_slice(
			            u8_bundle,
			            Nacl.box.nonceLength + Nacl.box.publicKeyLength
			        );

			        // decrypt the ciphertext using the private key
			        var u8_plain = Nacl.box.open(
			            u8_cipher,
			            u8_nonce,
			            keys.their_public || u8_sender_public,
			            keys.my_private
			        );

			        if (!u8_plain) { throw new Error('E_DECRYPTION_FAILURE'); }

			        // return the ciphertext and sender's public key
			        return {
			            content: u8_plain,
			            author: u8_sender_public,
			        };
			    };


			    // basically acts like an envelope marked only with a delivery address
			    var sealSecretLetter = Mailbox.sealSecretLetter = function (plain, keys) {
			        // decode string into u8
			        var u8_plain = decodeUTF8(plain);

			        // encrypt with your permanent private key and the mailbox's public key
			        var u8_letter = asymmetric_encrypt(u8_plain, {
			            their_public: keys.their_public,
			            my_private: keys.my_private,
			            my_public: keys.my_public,
			        });

			        // generate an ephemeral keypair or use the provided one
			        var u8_ephemeral_keypair = keys.ephemeral_keypair || Nacl.box.keyPair();

			        // seal with an ephemeral key
			        var u8_sealed = asymmetric_encrypt(u8_letter, {
			            their_public: keys.their_public,
			            my_private: u8_ephemeral_keypair.secretKey,
			            my_public: u8_ephemeral_keypair.publicKey,
			        });

			        // if we have a signing key, also sign the message
			        if (keys.signingKey) { u8_sealed = Nacl.sign(u8_sealed, keys.signingKey); }

			        // return the doubly-encrypted 'envelope' as a base64-encoded string
			        return encodeBase64(u8_sealed);
			    };

			    Mailbox.openOwnSecretLetter = function (b64_bundle, keys) {
			        // transform the b64 ciphertext into a Uint8Array
			        var u8_bundle = decodeBase64(b64_bundle);

			        // If the message is signed, remove the signature
			        // NOTE: no need to check the signature, it's already done serverside
			        if (keys.validateKey) { u8_bundle = u8_bundle.subarray(64); }

			        // open the sealed envelope with your ephemeral private key
			        // and throw away the ephemeral key used to seal it
			        var letter = asymmetric_decrypt(u8_bundle, {
			            my_private: keys.ephemeral_private,
			            their_public: keys.their_public
			        });

			        // read the internal content, remember its author
			        var u8_plain = asymmetric_decrypt(letter.content, {
			            my_private: keys.my_private,
			            their_public: keys.their_public
			        });

			        // return the content and author
			        return {
			            content: encodeUTF8(u8_plain.content),
			            author: encodeBase64(u8_plain.author),
			        };
			    };

			    var openSecretLetter = Mailbox.openSecretLetter = function (b64_bundle, keys) {
			        // transform the b64 ciphertext into a Uint8Array
			        var u8_bundle = decodeBase64(b64_bundle);

			        // If the message is signed, remove the signature
			        if (keys.validateKey) { u8_bundle = u8_bundle.subarray(64); }

			        // open the sealed envelope with your private key
			        // and throw away the ephemeral key used to seal it
			        var letter = asymmetric_decrypt(u8_bundle, {
			            my_private: keys.my_private,
			        });

			        // read the internal content, remember its author
			        var u8_plain = asymmetric_decrypt(letter.content, {
			            my_private: keys.my_private,
			        });

			        // return the content and author
			        return {
			            content: encodeUTF8(u8_plain.content),
			            author: encodeBase64(u8_plain.author),
			        };
			    };

			    Mailbox.createEncryptor = function (keys) {
			        // validate inputs
			        if (!keys || typeof(keys) !== 'object') {
			            return void console.error("invalid Mailbox.createEncryptor keys");
			        }

			        ['curvePublic', 'curvePrivate'].forEach(function (k) {
			            if (typeof(keys[k]) !== 'string') {
			                console.log(k);
			                throw new Error("Expected key was not present");
			            }
			        });

			        var u8_my_private = decodeBase64(keys.curvePrivate);
			        var u8_my_public = decodeBase64(keys.curvePublic);

			        var signingKey = keys.signingKey ? decodeBase64(keys.signingKey) : undefined;
			        var validateKey = keys.validateKey ? decodeBase64(keys.validateKey) : undefined;

			        return  {
			            // returns a base-64 encoded ciphertext bundle
			            // or null if decryption failed
			            encrypt: function (plain, recipient) {
			                // decode the recipient's key
			                var u8_their_public = decodeBase64(recipient);

			                // prepare an unmarked envelope for them
			                // or null if an error is thrown
			                try {
			                    var sealed = sealSecretLetter(plain, {
			                        signingKey: signingKey,
			                        ephemeral_keypair: keys.ephemeral_keypair,

			                        their_public: u8_their_public,

			                        my_private: u8_my_private,
			                        my_public: u8_my_public,
			                    });
			                    // return the base64-encoded ciphertext "envelope"
			                    return sealed;
			                } catch (e) {
			                    console.error(e);
			                    return null;
			                }
			            },
			            // return an object with content and author
			            // or null if decryption failed
			            decrypt: function (cipher) {
			                // open a letter from your mailbox
			                try {
			                    // return { content: UTF8, author: serializedCurve }
			                    return openSecretLetter(cipher, {
			                         validateKey: validateKey,
			                         my_private: u8_my_private,
			                    });
			                } catch (e) {
			                    console.error(e);
			                    return null;
			                }
			            },
			        };
			    };

			/*  Team encryption

			Much like mailbox encryption but intended for use cases where:
			1. a private signing key is required to write messages to a shared log
			2. a private decryption key is required to read messages
			3. authorship can be authenticated by those with the private decryption key
			4. authorship is unlinkable to anyone without the decryption key

			We assume:
			1. The private signing key will be distribute to privileged members of a group
			2. The private decryption key can be distributed to anyone who should be able to read messages
			3. It is safe for anyone to have the public encryption key
			4. We may want to allow either:
			    * write capabilities without read capabilities
			    * read capabilities without write capabilities
			5. The public validation key will be transmitted out of band to anyone who needs it

			*/

			    var Team = Crypto.Team = {};

			    var encryptForTeam = function (plain, keys) {
			        // sign(curve(curve(msg, author_curve), ephemeral_curve), signing_key)
			        var u8_plain = decodeUTF8(plain);

			        var u8_inner = asymmetric_encrypt(u8_plain, {
			            their_public: keys.team_curve_public,
			            my_private: keys.my_curve_private,
			            my_public: keys.my_curve_public,
			        });

			        var u8_ephemeral_keypair = Nacl.box.keyPair();

			        var u8_outer = asymmetric_encrypt(u8_inner, {
			            their_public: keys.team_curve_public,
			            my_private: u8_ephemeral_keypair.secretKey,
			            my_public: u8_ephemeral_keypair.publicKey,
			        });

			        return encodeBase64(Nacl.sign(u8_outer, keys.team_ed_private));
			    };

			    // INTERNAL USE ONLY
			    // throws on decryption or validation errors
			    var decryptForTeam = function (b64_bundle, keys, skipValidation) {
			        var u8_bundle = decodeBase64(b64_bundle);

			        var u8_outer;
			        if (skipValidation === true) {
			            u8_outer = u8_slice(u8_bundle, 64);
			        } else {
			            u8_outer = Nacl.sign.open(u8_bundle, keys.team_ed_public);
			        }

			        if (u8_outer === null) { throw new Error("E_VALIDATION_FAILURE"); }

			        // {content: u8, author: u8_curve_public (ephemeral) }
			        var inner = asymmetric_decrypt(u8_outer, {
			            my_private: keys.team_curve_private,
			        });

			        // {content: u8, author: u8_curve_public }
			        var u8_plain = asymmetric_decrypt(inner.content, {
			            my_private: keys.team_curve_private,
			        });

			        return {
			            content: encodeUTF8(u8_plain.content),
			            author: encodeBase64(u8_plain.author),
			        };
			    };

			    // external names => internal names
			    var team_key_map = {
			        teamCurvePublic: 'team_curve_public', // encrypt (to encrypt for)
			        teamCurvePrivate: 'team_curve_private', // decrypt (decryption)

			        myCurvePublic: 'my_curve_public', // encrypt (authorship inclusion)
			        myCurvePrivate: 'my_curve_private', // encrypt (encryption)

			        teamEdPublic: 'team_ed_public', // decrypt (validation)
			        teamEdPrivate: 'team_ed_private', // encrypt (signing)
			    };

			    var team_can_decrypt = function (K /* u8_keys */) {
			        return Boolean(
			            // team_curve_private (to read messages encrypted for the team)
			            K.team_curve_private && K.team_curve_private.length === Nacl.box.secretKeyLength &&
			            // team_sign_public (to validate that messages are signed by team members)
			            K.team_ed_public && K.team_ed_public.length === Nacl.sign.publicKeyLength
			        );
			    };

			    var team_can_encrypt = function (K /* u8_keys */) {
			        return Boolean(
			            // my_curve_private (for the inner authenticated encryption)
			            K.my_curve_private && K.my_curve_private.length === Nacl.box.secretKeyLength &&
			            // my_curve_public (for inclusion in the inner message)
			            K.my_curve_public && K.my_curve_public.length === Nacl.box.publicKeyLength &&
			            // team_curve_public (to encrypt for the team)
			            K.team_curve_public && K.team_curve_public.length === Nacl.box.publicKeyLength &&
			            // team_ed_private (to sign the final message)
			            K.team_ed_private && K.team_ed_private.length === Nacl.sign.secretKeyLength
			        );
			    };

			    var team_validate_own_keys = function (K) {
			        return Boolean(
			            K.curvePublic && decodeBase64(K.curvePublic).length === Nacl.box.publicKeyLength &&
			            K.curvePrivate && decodeBase64(K.curvePrivate).length === Nacl.box.secretKeyLength
			        );
			    };

			    var u8_stretch = function (u8) {
			        var hashed = Nacl.hash(u8);
			        return [
			            u8_slice(hashed, 0, 32),
			            u8_slice(hashed, 32)
			        ];
			    };

			    var merge = function (o1, o2) {
			        var o3 = JSON.parse(JSON.stringify(o1));
			        Object.keys(o2).forEach(function (k) {
			            o3[k] = o2[k];
			        });
			        return o3;
			    };

			    var u8_deriveGuestKeys = function (u8_seed2) {
			        // channel, team_curve_private, team_curve_public
			        var stretched = u8_stretch(u8_seed2);

			        var teamCurve = Nacl.box.keyPair.fromSecretKey(stretched[0]);
			        var u8_channel = u8_slice(stretched[1], 0, 16);

			        return {
			            channel: encodeHex(u8_channel),
			            teamCurvePublic: encodeBase64(teamCurve.publicKey),
			            teamCurvePrivate: encodeBase64(teamCurve.secretKey),
			            viewKeyStr: Crypto.b64RemoveSlashes(encodeBase64(u8_seed2)),
			        };
			    };

			    Team.deriveGuestKeys = function (seed2) {
			        return u8_deriveGuestKeys(decodeBase64(Crypto.b64AddSlashes(seed2)));
			    };

			    Team.createSeed = function () {
			        return Crypto.b64AddSlashes(encodeBase64(Nacl.randomBytes(18)));
			    };

			    Team.deriveMemberKeys = function (seed1, myKeys) {
			        var u8_seed1;
			        try {
			            u8_seed1 = decodeBase64(Crypto.b64AddSlashes(seed1));
			            if (u8_seed1.length < 18) { throw new Error("INVALID_SEED"); }
			        } catch (err) {
			            throw err;
			        }

			        // my_keys => {myCurvePublic, myCurvePrivate}
			        if (!team_validate_own_keys(myKeys)) { throw new Error('INVALID_OWN_KEYS'); }

			        var stretched = u8_stretch(u8_seed1);

			        // team_ed_private, team_ed_public (distributed via historyKeeper)
			        var teamEd = Nacl.sign.keyPair.fromSeed(stretched[0]);

			        // channel, team_curve_private, team_curve_public
			        var guestKeys = u8_deriveGuestKeys(stretched[1]);

			        return merge({
			            // your keys myCurvePublic, myCurvePrivate
			            myCurvePublic: myKeys.curvePublic,
			            myCurvePrivate: myKeys.curvePrivate,
			            // member keys (teamEdPrivate, teamEdPublic)
			            teamEdPrivate: encodeBase64(teamEd.secretKey),
			            teamEdPublic: encodeBase64(teamEd.publicKey),
			        }, guestKeys); // guest keys & info (channel, teamCurvePrivate, teamCurvePublic)
			    };

			    // returns an object
			    // any of: {encrypt}, {decrypt}, {encrypt, decrypt}
			    // throws if it is impossible to correctly create either method
			    // encrypt and decrypt take strings as input
			    // both log and return null in the event of internal errors
			    // decrypt can optionally skip validation if you trust the source of the message
			    Team.createEncryptor = function (keys) {
			        var u8_keys = {};
			        Object.keys(team_key_map).forEach(function (k) {
			            if (!keys[k]) { return; }
			            try {
			                u8_keys[team_key_map[k]] = decodeBase64(keys[k]);
			            } catch (err) {
			                console.log(k);
			                throw new Error('INVALID_KEY_SUPPLIED');
			            }
			        });

			        var out = {};

			        if (team_can_encrypt(u8_keys)) {
			            // (utf8_string) => base64_string || null
			            out.encrypt = function (plain) {
			                try {
			                    return encryptForTeam(plain, u8_keys);
			                } catch (e) {
			                    console.error(e);
			                    return null;
			                }
			            };
			        }

			        if (team_can_decrypt(u8_keys)) {
			            // (base64_string, skip_validation_bool) => {content: utf8_string, author: base64_string} || null
			            out.decrypt = function (cipher, skipValidation) {
			                try {
			                    return decryptForTeam(cipher, u8_keys, skipValidation);
			                } catch (e) {
			                    console.error(e);
			                    return null;
			                }
			            };
			        }

			        if (Object.keys(out).length === 0) { throw new Error("INVALID_TEAM_CONFIGURATION"); }

			        return out;
			    };


			    return Crypto;
			};

			    if (module.exports) {
			        module.exports = factory(requireNaclFast(), requireNaclUtil());
			    } else {
			        window.chainpad_crypto = factory(window.nacl);
			    }
			}());
		} (crypto));
		return crypto.exports;
	}

	var cryptoExports = requireCrypto();
	var Crypto = /*@__PURE__*/getDefaultExportFromCjs(cryptoExports);

	var naclFastExports = requireNaclFast();
	var nacl = /*@__PURE__*/getDefaultExportFromCjs(naclFastExports);

	var commonCredential = {exports: {}};

	var scryptAsync = {exports: {}};

	/*!
	 * Fast "async" scrypt implementation in JavaScript.
	 * Copyright (c) 2013-2015 Dmitry Chestnykh | BSD License
	 * https://github.com/dchest/scrypt-async-js
	 */

	var hasRequiredScryptAsync;

	function requireScryptAsync () {
		if (hasRequiredScryptAsync) return scryptAsync.exports;
		hasRequiredScryptAsync = 1;
		(function (module) {
			/*
			 * Limitation: doesn't support parallelization parameter greater than 1.
			 */

			/**
			 * scrypt(password, salt, logN, r, dkLen, [interruptStep], callback, [encoding])
			 *
			 * Derives a key from password and salt and calls callback
			 * with derived key as the only argument.
			 *
			 * Calculations are interrupted with setImmediate (or zero setTimeout) at the
			 * given interruptSteps to avoid freezing the browser. If interruptStep is not
			 * given, it defaults to 1000. If it's zero, the callback is called immediately
			 * after the calculation, avoiding setImmediate.
			 *
			 * @param {string|Array.<number>} password Password.
			 * @param {string|Array.<number>} salt Salt.
			 * @param {number}  logN  CPU/memory cost parameter (1 to 31).
			 * @param {number}  r     Block size parameter.
			 * @param {number}  dkLen Length of derived key.
			 * @param {number?} interruptStep (optional) Steps to split calculation with timeouts (default 1000).
			 * @param {function(string|Array.<number>)} callback Callback function.
			 * @param {string?} encoding (optional) Result encoding ("base64", "hex", or null).
			 *
			 */
			function scrypt(password, salt, logN, r, dkLen, interruptStep, callback, encoding) {

			  function SHA256(m) {
			    /** @const */ var K = [
			      0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b,
			      0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01,
			      0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7,
			      0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc,
			      0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152,
			      0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
			      0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
			      0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
			      0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
			      0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08,
			      0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f,
			      0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
			      0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
			    ];

			    var h0 = 0x6a09e667, h1 = 0xbb67ae85, h2 = 0x3c6ef372, h3 = 0xa54ff53a,
			        h4 = 0x510e527f, h5 = 0x9b05688c, h6 = 0x1f83d9ab, h7 = 0x5be0cd19,
			        w = new Array(64);

			    function blocks(p) {
			      var off = 0, len = p.length;
			      while (len >= 64) {
			        var a = h0, b = h1, c = h2, d = h3, e = h4, f = h5, g = h6, h = h7,
			            u, i, j, t1, t2;

			        for (i = 0; i < 16; i++) {
			          j = off + i*4;
			          w[i] = ((p[j] & 0xff)<<24) | ((p[j+1] & 0xff)<<16) |
			                 ((p[j+2] & 0xff)<<8) | (p[j+3] & 0xff);
			        }

			        for (i = 16; i < 64; i++) {
			          u = w[i-2];
			          t1 = ((u>>>17) | (u<<(32-17))) ^ ((u>>>19) | (u<<(32-19))) ^ (u>>>10);

			          u = w[i-15];
			          t2 = ((u>>>7) | (u<<(32-7))) ^ ((u>>>18) | (u<<(32-18))) ^ (u>>>3);

			          w[i] = (((t1 + w[i-7]) | 0) + ((t2 + w[i-16]) | 0)) | 0;
			        }

			        for (i = 0; i < 64; i++) {
			          t1 = ((((((e>>>6) | (e<<(32-6))) ^ ((e>>>11) | (e<<(32-11))) ^
			               ((e>>>25) | (e<<(32-25)))) + ((e & f) ^ (~e & g))) | 0) +
			               ((h + ((K[i] + w[i]) | 0)) | 0)) | 0;

			          t2 = ((((a>>>2) | (a<<(32-2))) ^ ((a>>>13) | (a<<(32-13))) ^
			               ((a>>>22) | (a<<(32-22)))) + ((a & b) ^ (a & c) ^ (b & c))) | 0;

			          h = g;
			          g = f;
			          f = e;
			          e = (d + t1) | 0;
			          d = c;
			          c = b;
			          b = a;
			          a = (t1 + t2) | 0;
			        }

			        h0 = (h0 + a) | 0;
			        h1 = (h1 + b) | 0;
			        h2 = (h2 + c) | 0;
			        h3 = (h3 + d) | 0;
			        h4 = (h4 + e) | 0;
			        h5 = (h5 + f) | 0;
			        h6 = (h6 + g) | 0;
			        h7 = (h7 + h) | 0;

			        off += 64;
			        len -= 64;
			      }
			    }

			    blocks(m);

			    var i, bytesLeft = m.length % 64,
			        bitLenHi = (m.length / 0x20000000) | 0,
			        bitLenLo = m.length << 3,
			        numZeros = (bytesLeft < 56) ? 56 : 120,
			        p = m.slice(m.length - bytesLeft, m.length);

			    p.push(0x80);
			    for (i = bytesLeft + 1; i < numZeros; i++) p.push(0);
			    p.push((bitLenHi>>>24) & 0xff);
			    p.push((bitLenHi>>>16) & 0xff);
			    p.push((bitLenHi>>>8)  & 0xff);
			    p.push((bitLenHi>>>0)  & 0xff);
			    p.push((bitLenLo>>>24) & 0xff);
			    p.push((bitLenLo>>>16) & 0xff);
			    p.push((bitLenLo>>>8)  & 0xff);
			    p.push((bitLenLo>>>0)  & 0xff);

			    blocks(p);

			    return [
			      (h0>>>24) & 0xff, (h0>>>16) & 0xff, (h0>>>8) & 0xff, (h0>>>0) & 0xff,
			      (h1>>>24) & 0xff, (h1>>>16) & 0xff, (h1>>>8) & 0xff, (h1>>>0) & 0xff,
			      (h2>>>24) & 0xff, (h2>>>16) & 0xff, (h2>>>8) & 0xff, (h2>>>0) & 0xff,
			      (h3>>>24) & 0xff, (h3>>>16) & 0xff, (h3>>>8) & 0xff, (h3>>>0) & 0xff,
			      (h4>>>24) & 0xff, (h4>>>16) & 0xff, (h4>>>8) & 0xff, (h4>>>0) & 0xff,
			      (h5>>>24) & 0xff, (h5>>>16) & 0xff, (h5>>>8) & 0xff, (h5>>>0) & 0xff,
			      (h6>>>24) & 0xff, (h6>>>16) & 0xff, (h6>>>8) & 0xff, (h6>>>0) & 0xff,
			      (h7>>>24) & 0xff, (h7>>>16) & 0xff, (h7>>>8) & 0xff, (h7>>>0) & 0xff
			    ];
			  }

			  function PBKDF2_HMAC_SHA256_OneIter(password, salt, dkLen) {
			    // compress password if it's longer than hash block length
			    password = password.length <= 64 ? password : SHA256(password);

			    var i, innerLen = 64 + salt.length + 4,
			        inner = new Array(innerLen),
			        outerKey = new Array(64),
			        dk = [];

			    // inner = (password ^ ipad) || salt || counter
			    for (i = 0; i < 64; i++) inner[i] = 0x36;
			    for (i = 0; i < password.length; i++) inner[i] ^= password[i];
			    for (i = 0; i < salt.length; i++) inner[64+i] = salt[i];
			    for (i = innerLen - 4; i < innerLen; i++) inner[i] = 0;

			    // outerKey = password ^ opad
			    for (i = 0; i < 64; i++) outerKey[i] = 0x5c;
			    for (i = 0; i < password.length; i++) outerKey[i] ^= password[i];

			    // increments counter inside inner
			    function incrementCounter() {
			      for (var i = innerLen-1; i >= innerLen-4; i--) {
			        inner[i]++;
			        if (inner[i] <= 0xff) return;
			        inner[i] = 0;
			      }
			    }

			    // output blocks = SHA256(outerKey || SHA256(inner)) ...
			    while (dkLen >= 32) {
			      incrementCounter();
			      dk = dk.concat(SHA256(outerKey.concat(SHA256(inner))));
			      dkLen -= 32;
			    }
			    if (dkLen > 0) {
			      incrementCounter();
			      dk = dk.concat(SHA256(outerKey.concat(SHA256(inner))).slice(0, dkLen));
			    }
			    return dk;
			  }

			  function salsaXOR(tmp, B, bin, bout) {
			    var j0  = tmp[0]  ^ B[bin++],
			        j1  = tmp[1]  ^ B[bin++],
			        j2  = tmp[2]  ^ B[bin++],
			        j3  = tmp[3]  ^ B[bin++],
			        j4  = tmp[4]  ^ B[bin++],
			        j5  = tmp[5]  ^ B[bin++],
			        j6  = tmp[6]  ^ B[bin++],
			        j7  = tmp[7]  ^ B[bin++],
			        j8  = tmp[8]  ^ B[bin++],
			        j9  = tmp[9]  ^ B[bin++],
			        j10 = tmp[10] ^ B[bin++],
			        j11 = tmp[11] ^ B[bin++],
			        j12 = tmp[12] ^ B[bin++],
			        j13 = tmp[13] ^ B[bin++],
			        j14 = tmp[14] ^ B[bin++],
			        j15 = tmp[15] ^ B[bin++],
			        u, i;

			    var x0 = j0, x1 = j1, x2 = j2, x3 = j3, x4 = j4, x5 = j5, x6 = j6, x7 = j7,
			        x8 = j8, x9 = j9, x10 = j10, x11 = j11, x12 = j12, x13 = j13, x14 = j14,
			        x15 = j15;

			    for (i = 0; i < 8; i += 2) {
			      u =  x0 + x12;   x4 ^= u<<7  | u>>>(32-7);
			      u =  x4 +  x0;   x8 ^= u<<9  | u>>>(32-9);
			      u =  x8 +  x4;  x12 ^= u<<13 | u>>>(32-13);
			      u = x12 +  x8;   x0 ^= u<<18 | u>>>(32-18);

			      u =  x5 +  x1;   x9 ^= u<<7  | u>>>(32-7);
			      u =  x9 +  x5;  x13 ^= u<<9  | u>>>(32-9);
			      u = x13 +  x9;   x1 ^= u<<13 | u>>>(32-13);
			      u =  x1 + x13;   x5 ^= u<<18 | u>>>(32-18);

			      u = x10 +  x6;  x14 ^= u<<7  | u>>>(32-7);
			      u = x14 + x10;   x2 ^= u<<9  | u>>>(32-9);
			      u =  x2 + x14;   x6 ^= u<<13 | u>>>(32-13);
			      u =  x6 +  x2;  x10 ^= u<<18 | u>>>(32-18);

			      u = x15 + x11;   x3 ^= u<<7  | u>>>(32-7);
			      u =  x3 + x15;   x7 ^= u<<9  | u>>>(32-9);
			      u =  x7 +  x3;  x11 ^= u<<13 | u>>>(32-13);
			      u = x11 +  x7;  x15 ^= u<<18 | u>>>(32-18);

			      u =  x0 +  x3;   x1 ^= u<<7  | u>>>(32-7);
			      u =  x1 +  x0;   x2 ^= u<<9  | u>>>(32-9);
			      u =  x2 +  x1;   x3 ^= u<<13 | u>>>(32-13);
			      u =  x3 +  x2;   x0 ^= u<<18 | u>>>(32-18);

			      u =  x5 +  x4;   x6 ^= u<<7  | u>>>(32-7);
			      u =  x6 +  x5;   x7 ^= u<<9  | u>>>(32-9);
			      u =  x7 +  x6;   x4 ^= u<<13 | u>>>(32-13);
			      u =  x4 +  x7;   x5 ^= u<<18 | u>>>(32-18);

			      u = x10 +  x9;  x11 ^= u<<7  | u>>>(32-7);
			      u = x11 + x10;   x8 ^= u<<9  | u>>>(32-9);
			      u =  x8 + x11;   x9 ^= u<<13 | u>>>(32-13);
			      u =  x9 +  x8;  x10 ^= u<<18 | u>>>(32-18);

			      u = x15 + x14;  x12 ^= u<<7  | u>>>(32-7);
			      u = x12 + x15;  x13 ^= u<<9  | u>>>(32-9);
			      u = x13 + x12;  x14 ^= u<<13 | u>>>(32-13);
			      u = x14 + x13;  x15 ^= u<<18 | u>>>(32-18);
			    }

			    B[bout++] = tmp[0]  = (x0  + j0)  | 0;
			    B[bout++] = tmp[1]  = (x1  + j1)  | 0;
			    B[bout++] = tmp[2]  = (x2  + j2)  | 0;
			    B[bout++] = tmp[3]  = (x3  + j3)  | 0;
			    B[bout++] = tmp[4]  = (x4  + j4)  | 0;
			    B[bout++] = tmp[5]  = (x5  + j5)  | 0;
			    B[bout++] = tmp[6]  = (x6  + j6)  | 0;
			    B[bout++] = tmp[7]  = (x7  + j7)  | 0;
			    B[bout++] = tmp[8]  = (x8  + j8)  | 0;
			    B[bout++] = tmp[9]  = (x9  + j9)  | 0;
			    B[bout++] = tmp[10] = (x10 + j10) | 0;
			    B[bout++] = tmp[11] = (x11 + j11) | 0;
			    B[bout++] = tmp[12] = (x12 + j12) | 0;
			    B[bout++] = tmp[13] = (x13 + j13) | 0;
			    B[bout++] = tmp[14] = (x14 + j14) | 0;
			    B[bout++] = tmp[15] = (x15 + j15) | 0;
			  }

			  function blockCopy(dst, di, src, si, len) {
			    while (len--) dst[di++] = src[si++];
			  }

			  function blockXOR(dst, di, src, si, len) {
			    while (len--) dst[di++] ^= src[si++];
			  }

			  function blockMix(tmp, B, bin, bout, r) {
			    blockCopy(tmp, 0, B, bin + (2*r-1)*16, 16);
			    for (var i = 0; i < 2*r; i += 2) {
			      salsaXOR(tmp, B, bin + i*16,      bout + i*8);
			      salsaXOR(tmp, B, bin + i*16 + 16, bout + i*8 + r*16);
			    }
			  }

			  function integerify(B, bi, r) {
			    return B[bi+(2*r-1)*16];
			  }

			  function stringToUTF8Bytes(s) {
			      var arr = [];
			      for (var i = 0; i < s.length; i++) {
			          var c = s.charCodeAt(i);
			          if (c < 128) {
			              arr.push(c);
			          } else if (c > 127 && c < 2048) {
			              arr.push((c>>6) | 192);
			              arr.push((c & 63) | 128);
			          } else {
			              arr.push((c>>12) | 224);
			              arr.push(((c>>6) & 63) | 128);
			              arr.push((c & 63) | 128);
			          }
			      }
			      return arr;
			  }

			  function bytesToHex(p) {
			    /** @const */
			    var enc = '0123456789abcdef'.split('');

			    var len = p.length,
			        arr = [],
			        i = 0;

			    for (; i < len; i++) {
			        arr.push(enc[(p[i]>>>4) & 15]);
			        arr.push(enc[(p[i]>>>0) & 15]);
			    }
			    return arr.join('');
			  }

			  function bytesToBase64(p) {
			    /** @const */
			    var enc = ('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz' +
			              '0123456789+/').split('');

			    var len = p.length,
			        arr = [],
			        i = 0,
			        a, b, c, t;

			    while (i < len) {
			      a = i < len ? p[i++] : 0;
			      b = i < len ? p[i++] : 0;
			      c = i < len ? p[i++] : 0;
			      t = (a << 16) + (b << 8) + c;
			      arr.push(enc[(t >>> 3 * 6) & 63]);
			      arr.push(enc[(t >>> 2 * 6) & 63]);
			      arr.push(enc[(t >>> 1 * 6) & 63]);
			      arr.push(enc[(t >>> 0 * 6) & 63]);
			    }
			    if (len % 3 > 0) {
			      arr[arr.length-1] = '=';
			      if (len % 3 === 1) arr[arr.length-2] = '=';
			    }
			    return arr.join('');
			  }


			  // Generate key.

			  // Set parallelization parameter to 1.
			  var p = 1;

			  if (logN < 1 || logN > 31)
			    throw new Error('scrypt: logN not be between 1 and 31');

			  var MAX_INT = (1<<31)>>>0,
			      N = (1<<logN)>>>0,
			      XY, V, B, tmp;

			  if (r*p >= 1<<30 || r > MAX_INT/128/p || r > MAX_INT/256 || N > MAX_INT/128/r)
			    throw new Error('scrypt: parameters are too large');

			  // Decode strings.
			  if (typeof password === 'string')
			    password = stringToUTF8Bytes(password);
			  if (typeof salt === 'string')
			    salt = stringToUTF8Bytes(salt);

			  if (typeof Int32Array !== 'undefined') {
			    //XXX We can use Uint32Array, but Int32Array is faster in Safari.
			    XY = new Int32Array(64*r);
			    V = new Int32Array(32*N*r);
			    tmp = new Int32Array(16);
			  } else {
			    XY = [];
			    V = [];
			    tmp = new Array(16);
			  }
			  B = PBKDF2_HMAC_SHA256_OneIter(password, salt, p*128*r);

			  var xi = 0, yi = 32 * r;

			  function smixStart() {
			    for (var i = 0; i < 32*r; i++) {
			      var j = i*4;
			      XY[xi+i] = ((B[j+3] & 0xff)<<24) | ((B[j+2] & 0xff)<<16) |
			                 ((B[j+1] & 0xff)<<8)  | ((B[j+0] & 0xff)<<0);
			    }
			  }

			  function smixStep1(start, end) {
			    for (var i = start; i < end; i += 2) {
			      blockCopy(V, i*(32*r), XY, xi, 32*r);
			      blockMix(tmp, XY, xi, yi, r);

			      blockCopy(V, (i+1)*(32*r), XY, yi, 32*r);
			      blockMix(tmp, XY, yi, xi, r);
			    }
			  }

			  function smixStep2(start, end) {
			    for (var i = start; i < end; i += 2) {
			      var j = integerify(XY, xi, r) & (N-1);
			      blockXOR(XY, xi, V, j*(32*r), 32*r);
			      blockMix(tmp, XY, xi, yi, r);

			      j = integerify(XY, yi, r) & (N-1);
			      blockXOR(XY, yi, V, j*(32*r), 32*r);
			      blockMix(tmp, XY, yi, xi, r);
			    }
			  }

			  function smixFinish() {
			    for (var i = 0; i < 32*r; i++) {
			      var j = XY[xi+i];
			      B[i*4+0] = (j>>>0)  & 0xff;
			      B[i*4+1] = (j>>>8)  & 0xff;
			      B[i*4+2] = (j>>>16) & 0xff;
			      B[i*4+3] = (j>>>24) & 0xff;
			    }
			  }

			  var nextTick = (typeof setImmediate !== 'undefined') ? setImmediate : setTimeout;

			  function interruptedFor(start, end, step, fn, donefn) {
			    (function performStep() {
			      nextTick(function() {
			        fn(start, start + step < end ? start + step : end);
			        start += step;
			        if (start < end)
			          performStep();
			        else
			          donefn();
			        });
			    })();
			  }

			  function getResult(enc) {
			      var result = PBKDF2_HMAC_SHA256_OneIter(password, B, dkLen);
			      if (enc === 'base64')
			        return bytesToBase64(result);
			      else if (enc === 'hex')
			        return bytesToHex(result);
			      else
			        return result;
			  }

			  if (typeof interruptStep === 'function') {
			    // Called as: scrypt(...,      callback, [encoding])
			    //  shifting: scrypt(..., interruptStep,  callback, [encoding])
			    encoding = callback;
			    callback = interruptStep;
			    interruptStep = 1000;
			  }

			  if (interruptStep <= 0) {
			    //
			    // Blocking async variant, calls callback.
			    //
			    smixStart();
			    smixStep1(0, N);
			    smixStep2(0, N);
			    smixFinish();
			    callback(getResult(encoding));

			  } else {
			    //
			    // Async variant with interruptions, calls callback.
			    //
			    smixStart();
			    interruptedFor(0, N, interruptStep*2, smixStep1, function() {
			      interruptedFor(0, N, interruptStep*2, smixStep2, function () {
			        smixFinish();
			        callback(getResult(encoding));
			      });
			    });
			  }
			}

			module.exports = scrypt;
		} (scryptAsync));
		return scryptAsync.exports;
	}

	var hasRequiredCommonCredential;

	function requireCommonCredential () {
		if (hasRequiredCommonCredential) return commonCredential.exports;
		hasRequiredCommonCredential = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(function () {
			var factory = function (AppConfig = {}, Scrypt) {
			    var Cred = {};

			    Cred.setCustomize = data => {
			        AppConfig = data.AppConfig;
			    };

			    Cred.MINIMUM_PASSWORD_LENGTH = typeof(AppConfig.minimumPasswordLength) === 'number'?
			        AppConfig.minimumPasswordLength: 8; // TODO 14 or higher is a decent default for 2023

			    Cred.MINIMUM_NAME_LENGTH = 1;
			    Cred.MAXIMUM_NAME_LENGTH = 64;

			    // https://stackoverflow.com/questions/46155/how-to-validate-an-email-address-in-javascript
			    Cred.isEmail = function (email) {
			        var re = /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/;
			        return re.test(String(email).toLowerCase());
			    };

			    Cred.isLongEnoughPassword = function (passwd) {
			        return passwd.length >= Cred.MINIMUM_PASSWORD_LENGTH;
			    };

			    var isString = Cred.isString = function (x) {
			        return typeof(x) === 'string';
			    };

			    // Maximum username length is enforced at registration time
			    // rather than in this function
			    // in order to maintain backwards compatibility with accounts
			    // that might have already registered with a longer name.
			    Cred.isValidUsername = function (name) {
			        return !!(isString(name) && name.length >= Cred.MINIMUM_NAME_LENGTH);
			    };

			    Cred.isValidPassword = function (passwd) {
			        return !!(passwd && isString(passwd));
			    };

			    Cred.passwordsMatch = function (a, b) {
			        return isString(a) && isString(b) && a === b;
			    };

			    Cred.customSalt = function () {
			        return typeof(AppConfig.loginSalt) === 'string'?
			            AppConfig.loginSalt: '';
			    };

			    Cred.deriveFromPassphrase = function (username, password, len, cb) {
			        Scrypt(password,
			            username + Cred.customSalt(), // salt
			            8, // memoryCost (n)
			            1024, // block size parameter (r)
			            len || 128, // dkLen
			            200, // interruptStep
			            cb,
			            undefined); // format, could be 'base64'
			    };

			    Cred.dispenser = function (bytes) {
			        var entropy = {
			            used: 0,
			        };

			        // crypto hygeine
			        var consume = function (n) {
			            // explode if you run out of bytes
			            if (entropy.used + n > bytes.length) {
			                throw new Error('exceeded available entropy');
			            }
			            if (typeof(n) !== 'number') { throw new Error('expected a number'); }
			            if (n <= 0) {
			                throw new Error('expected to consume a positive number of bytes');
			            }

			            // grab an unused slice of the entropy
			            // Note: Internet Explorer doesn't support .slice on Uint8Array
			            var A;
			            if (bytes.slice) {
			                A = bytes.slice(entropy.used, entropy.used + n);
			            } else {
			                A = bytes.subarray(entropy.used, entropy.used + n);
			            }

			            // account for the bytes you used so you don't reuse bytes
			            entropy.used += n;

			            //console.info("%s bytes of entropy remaining", bytes.length - entropy.used);
			            return A;
			        };

			        return consume;
			    };

			    return Cred;
			};

			    if (module.exports) {
			        module.exports = factory(
			            undefined, //require("../../customize.dist/application_config.js"),
			            requireScryptAsync()
			        );
			    }
			}());
		} (commonCredential));
		return commonCredential.exports;
	}

	var commonCredentialExports = requireCommonCredential();
	var Credential = /*@__PURE__*/getDefaultExportFromCjs(commonCredentialExports);

	var commonHash = {exports: {}};

	var commonUtil$1 = {exports: {}};

	var commonUtil = commonUtil$1.exports;

	var hasRequiredCommonUtil;

	function requireCommonUtil () {
		if (hasRequiredCommonUtil) return commonUtil$1.exports;
		hasRequiredCommonUtil = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(function (window) {
			const factory = (NaclUtil) => {
			    var Util = window.CryptPad_Util = {};

			    // polyfill for atob in case you're using this from node...
			    window.atob = window.atob || function (str) { return Buffer.from(str, 'base64').toString('binary'); };
			    window.btoa = window.btoa || function (str) { return Buffer.from(str, 'binary').toString('base64'); };

			    Util.encodeBase64 = u8 => {
			        if (typeof (u8?.toBase64) === "function") {
			            return u8.toBase64();
			        }
			        return NaclUtil.encodeBase64(u8);
			    };
			    Util.decodeBase64 = str => {
			        if (typeof(Uint8Array?.fromBase64) === "function") {
			            return Uint8Array.fromBase64(str);
			        }
			        let i = str.length % 4;
			        if (i) { str += '='.repeat(4-i); }
			        return NaclUtil.decodeBase64(str);
			    };
			    Util.encodeUTF8 = NaclUtil.encodeUTF8;
			    Util.decodeUTF8 = NaclUtil.decodeUTF8;

			    Util.slice = function (A, start, end) {
			        return Array.prototype.slice.call(A, start, end);
			    };

			    Util.shuffleArray = function (a) {
			        for (var i = a.length - 1; i > 0; i--) {
			            var j = Math.floor(Math.random() * (i + 1));
			            var tmp = a[i];
			            a[i] = a[j];
			            a[j] = tmp;
			        }
			    };

			    Util.bake = function (f, args) {
			        if (typeof(args) === 'undefined') { args = []; }
			        if (!Array.isArray(args)) { args = [args]; }
			        return function () {
			            return f.apply(null, args);
			        };
			    };

			    Util.both = function (pre, post) {
			        if (typeof(pre) !== 'function') { throw new Error('INVALID_USAGE'); }
			        if (typeof(post) !== 'function') { post = function (x) { return x; }; }
			        return function () {
			            pre.apply(null, arguments);
			            return post.apply(null, arguments);
			        };
			    };

			    Util.clone = function (o) {
			        if (o === undefined || o === null) { return o; }
			        return JSON.parse(JSON.stringify(o));
			    };

			    Util.serializeError = function (err) {
			        if (!(err instanceof Error)) { return err; }
			        var ser = {};
			        Object.getOwnPropertyNames(err).forEach(function (key) {
			            ser[key] = err[key];
			        });
			        return ser;
			    };

			    Util.tryParse = function (s) {
			        try { return JSON.parse(s); } catch (e) { return;}
			    };

			    Util.mkAsync = function (f, ms) {
			        if (typeof(f) !== 'function') {
			            throw new Error('EXPECTED_FUNCTION');
			        }
			        return function () {
			            var args = Array.prototype.slice.call(arguments);
			            setTimeout(function () {
			                f.apply(null, args);
			            }, ms);
			        };
			    };

			    // If once is true, after the event has been fired, any further handlers which are
			    // registered will fire immediately, and this type of event cannot be fired twice.
			    Util.mkEvent = function (once) {
			        var handlers = [];
			        var fired = false;
			        let promiseResolve;

			        const promise = new Promise(resolve => {
			            promiseResolve = resolve;
			        });

			        return {
			            reg: function (cb) {
			                if (once && fired) { return void setTimeout(cb); }
			                handlers.push(cb);
			            },
			            unreg: function (cb) {
			                if (handlers.indexOf(cb) === -1) {
			                    return void console.log("event handler was already unregistered");
			                }
			                handlers.splice(handlers.indexOf(cb), 1);
			            },
			            fire: function () {
			                if (once && fired) { return; }
			                var args = Array.prototype.slice.call(arguments);
			                if (!fired) { promiseResolve.apply(null, args); }
			                fired = true;
			                handlers.forEach(function (h) { h.apply(null, args); });
			            },
			            // Since a promise can only resolve once only the 1st call to fire() is reflected here. Even is `once` is `false`.
			            promise
			        };
			    };

			    Util.mkTimeout = function (_f, ms) {
			        ms = ms || 0;
			        var f = Util.once(_f);

			        var timeout = setTimeout(function () {
			            f('TIMEOUT');
			        }, ms);

			        return Util.both(f, function () {
			            clearTimeout(timeout);
			        });
			    };

			    Util.onClickEnter = function ($element, handler, cfg) {
			        $element.on('click keydown', function (e) {
			            var isClick = e.type === 'click';
			            var isEnter = e.type === 'keydown' && e.which === 13;
			            var isSpace = e.type === 'keydown' && e.which === 32 && cfg && cfg.space;
			            if (!isClick && !isEnter && !isSpace) { return; }

			            // "enter" on a button triggers a click, disable it
			            if (e.type === 'keydown') { e.preventDefault(); }

			            handler(e);
			        });
			    };

			    Util.response = function (errorHandler) {
			        var pending = {};
			        var timeouts = {};

			        if (typeof(errorHandler) !== 'function') {
			            errorHandler = function (label) {
			                throw new Error(label);
			            };
			        }

			        var clear = function (id) {
			            clearTimeout(timeouts[id]);
			            delete timeouts[id];
			            delete pending[id];
			        };

			        var expect = function (id, fn, ms) {
			            if (typeof(id) !== 'string') { errorHandler('EXPECTED_STRING'); }
			            if (typeof(fn) !== 'function') { errorHandler('EXPECTED_CALLBACK'); }
			            pending[id] = fn;
			            if (typeof(ms) === 'number' && ms) {
			                timeouts[id] = setTimeout(function () {
			                    if (typeof(pending[id]) === 'function') { pending[id]('TIMEOUT'); }
			                    clear(id);
			                }, ms);
			            }
			        };

			        var handle = function (id, args) {
			            var fn = pending[id];
			            if (typeof(fn) !== 'function') {
			                return void errorHandler("MISSING_CALLBACK", {
			                    id: id,
			                    args: args,
			                });
			            }
			            try {
			                fn.apply(null, Array.isArray(args)? args : [args]);
			            } catch (err) {
			                errorHandler('HANDLER_ERROR', {
			                    error: err,
			                    id: id,
			                    args: args,
			                });
			            }
			            clear(id);
			        };

			        return {
			            clear: clear,
			            expected: function (id) {
			                return Boolean(pending[id]);
			            },
			            expectation: function (id) {
			                return pending[id];
			            },
			            expect: expect,
			            handle: handle,
			            _pending: pending,
			        };
			    };

			    Util.inc = function (map, key, val) {
			        map[key] = (map[key] || 0) + (typeof(val) === 'number'? val: 1);
			    };

			    Util.values = function (obj) {
			        return Object.keys(obj).map(function (k) {
			            return obj[k];
			        });
			    };

			    Util.find = function (map, path) {
			        var l = path.length;
			        for (var i = 0; i < l; i++) {
			            if (typeof(map[path[i]]) === 'undefined') { return; }
			            map = map[path[i]];
			        }
			        return map;
			    };

			    Util.uid = function () {
			        return Number(Math.floor(Math.random() * Number.MAX_SAFE_INTEGER))
			            .toString(32).replace(/\./g, '');
			    };

			    Util.guid = function (map) {
			        var id = Util.uid();
			        // the guid (globally unique id) is valid if it does already exist in the map
			        if (typeof(map[id]) === 'undefined') { return id; }
			        // otherwise try again
			        return Util.guid(map);
			    };

			    Util.fixHTML = function (str) {
			        if (!str) { return ''; }
			        return str.replace(/[<>&"']/g, function (x) {
			            return ({ "<": "&lt;", ">": "&gt", "&": "&amp;", '"': "&#34;", "'": "&#39;" })[x];
			        });
			    };

			    Util.hexToBase64 = function (hex) {
			        var hexArray = hex
			            .replace(/\r|\n/g, "")
			            .replace(/([\da-fA-F]{2}) ?/g, "0x$1 ")
			            .replace(/ +$/, "")
			            .split(" ");
			        var byteString = String.fromCharCode.apply(null, hexArray);
			        return window.btoa(byteString).replace(/\//g, '-').replace(/=+$/, '');
			    };

			    Util.base64ToHex = function (b64String) {
			        var hexArray = [];
			        window.atob(b64String.replace(/-/g, '/')).split("").forEach(function(e){
			            var h = e.charCodeAt(0).toString(16);
			            if (h.length === 1) { h = "0"+h; }
			            hexArray.push(h);
			        });
			        return hexArray.join("");
			    };

			    Util.uint8ArrayToHex = function (bytes) {
			        var hexString = '';
			        for (var i = 0; i < bytes.length; i++) {
			            if (bytes[i] < 16) { hexString += '0'; }
			            hexString += bytes[i].toString(16);
			        }
			        return hexString;
			    };

			    Util.hexToUint8Array = function (hexString) {
			        var bytes = new Uint8Array(Math.ceil(hexString.length / 2));
			        for (var i = 0; i < bytes.length; i++) {
			            bytes[i] = parseInt(hexString.substr(i * 2, 2), 16);
			        }
			        return bytes;
			    };

			    // given an array of Uint8Arrays, return a new Array with all their values
			    Util.uint8ArrayJoin = function (AA) {
			        var l = 0;
			        var i = 0;
			        for (; i < AA.length; i++) { l += AA[i].length; }
			        var C = new Uint8Array(l);

			        i = 0;
			        for (var offset = 0; i < AA.length; i++) {
			            C.set(AA[i], offset);
			            offset += AA[i].length;
			        }
			        return C;
			    };

			    Util.escapeKeyCharacters = function (key) {
			        return key && key.replace && key.replace(/\//g, '-');
			    };

			    Util.unescapeKeyCharacters = function (key) {
			        return key.replace(/\-/g, '/');
			    };

			    Util.deduplicateString = function (array) {
			        return Array.from(new Set(array));
			    };

			    /*
			     *  Saving files
			     */
			    Util.fixFileName = function (filename) {
			        return filename.replace(/ /g, '-').replace(/[\/\?]/g, '_')
			            .replace(/_+/g, '_');
			    };

			    var oneKilobyte = 1024;
			    var oneMegabyte = 1024 * oneKilobyte;
			    var oneGigabyte = 1024 * oneMegabyte;

			    Util.bytesToGigabytes = function (bytes) {
			        return Math.ceil(bytes / oneGigabyte * 100) / 100;
			    };

			    Util.bytesToMegabytes = function (bytes) {
			        return Math.ceil(bytes / oneMegabyte * 100) / 100;
			    };

			    Util.bytesToKilobytes = function (bytes) {
			        return Math.ceil(bytes / oneKilobyte * 100) / 100;
			    };

			    Util.magnitudeOfBytes = function (bytes) {
			        if (bytes >= oneGigabyte) { return 'GB'; }
			        else if (bytes >= oneMegabyte) { return 'MB'; }
			        else { return 'KB'; }
			    };

			    // given a path, asynchronously return an arraybuffer
			    var getCacheKey = function (src) {
			        var _src = src.replace(/(\/)*$/, ''); // Remove trailing slashes
			        var idx = _src.lastIndexOf('/');
			        var cacheKey = _src.slice(idx+1);
			        if (!/^[a-f0-9]{48}$/.test(cacheKey)) { cacheKey = undefined; }
			        return cacheKey;
			    };


			    Util.getBlock = function (src, opt, cb) {
			        var CB = Util.once(Util.mkAsync(cb));

			        var headers = {};

			        if (typeof(opt.bearer) === 'string' && opt.bearer) {
			            headers.authorization = `Bearer ${opt.bearer}`;
			        }


			        fetch(src, {
			            method: 'GET',
			            credentials: 'include',
			            headers: headers,
			        }).then(response => {
			            if (response.ok) {
			                // TODO this should probably be returned as an arraybuffer or something rather than a promise
			                // this is resulting in some code duplication
			                return void CB(void 0, response);
			            }
			            if (response.status === 401 || response.status === 404) {
			                response.json().then((data) => {
			                    CB(response.status, data);
			                }).catch(() => {
			                    CB(response.status);
			                });

			                return;
			            }
			            CB(response.status, response);
			        }).catch(error => {
			            CB(error);
			        });
			    };


			    Util.fetchApi = function (origin, type, ignoreCache, cb) {
			        const url = new URL(origin);
			        url.pathname = `api/${type}`;
			        let href = url.href + (ignoreCache ? '?'+(+new Date()) : '');
			        if (typeof(self) !== "undefined" && self.crypto) {
			            // Browser
			            fetch(href).then(res => {
			                if (!res.ok) {
			                    throw new Error(`Fetch error: ${res.status}`);
			                }
			                return res.text();
			            }).then(body => {
			                cb(JSON.parse(body.slice(27,-5)));
			            }).catch(err => {
			                console.error(err.message);
			                cb({});
			            });
			        }
			    };

			    Util.fetch = function (src, cb, progress, cache) {
			        var CB = Util.once(Util.mkAsync(cb));

			        var cacheKey = getCacheKey(src);
			        var getBlobCache = function (id, cb) {
			            if (!cache || typeof(cache.getBlobCache) !== "function") { return void cb('EINVAL'); }
			            cache.getBlobCache(id, cb);
			        };
			        var setBlobCache = function (id, u8, cb) {
			            if (!cache || typeof(cache.setBlobCache) !== "function") { return void cb('EINVAL'); }
			            cache.setBlobCache(id, u8, cb);
			        };

			        var xhr;

			        var fetch = function () {
			            xhr = new XMLHttpRequest();
			            xhr.open("GET", src, true);
			            if (progress) {
			                xhr.addEventListener("progress", function (evt) {
			                    if (evt.lengthComputable) {
			                        var percentComplete = evt.loaded / evt.total;
			                        progress(percentComplete);
			                    }
			                }, false);
			            }
			            xhr.responseType = "arraybuffer";
			            xhr.onerror = function (err) { CB(err); };
			            xhr.onload = function () {
			                if (/^4/.test(''+this.status)) {
			                    return CB('XHR_ERROR');
			                }

			                var arrayBuffer = xhr.response;
			                if (arrayBuffer) {
			                    var u8 = new Uint8Array(arrayBuffer);
			                    if (cacheKey) {
			                        return void setBlobCache(cacheKey, u8, function () {
			                            CB(null, u8);
			                        });
			                    }
			                    return void CB(void 0, u8);
			                }
			                CB('ENOENT');
			            };
			            xhr.send(null);
			        };

			        if (!cacheKey) { return void fetch(); }

			        getBlobCache(cacheKey, function (err, u8) {
			            if (err || !u8) { return void fetch(); }
			            CB(void 0, u8);
			        });

			        return {
			            cancel: function () {
			                if (xhr && xhr.abort) { xhr.abort(); }
			            }
			        };
			    };

			    Util.dataURIToBlob = function (dataURI) {
			        var byteString = atob(dataURI.split(',')[1]);
			        var mimeString = dataURI.split(',')[0].split(':')[1].split(';')[0];

			        // write the bytes of the string to an ArrayBuffer
			        var ab = new ArrayBuffer(byteString.length);
			        var ia = new Uint8Array(ab);
			        for (var i = 0; i < byteString.length; i++) {
			            ia[i] = byteString.charCodeAt(i);
			        }

			        // write the ArrayBuffer to a blob, and you're done
			        var bb = new Blob([ab], {type: mimeString});
			        return bb;
			    };

			    Util.throttle = function (f, ms) {
			        var last = 0;
			        var to;
			        var args;

			        var defer = function (delay) {
			            // no timeout: run function `f` in `ms` milliseconds
			            // unless `g` is called again in the meantime
			            to = setTimeout(function () {
			                // wipe the current timeout handler
			                to = undefined;

			                // take the current time
			                var now = +new Date();
			                // compute time passed since `last`
			                var diff = now - last;
			                if (diff < ms) {
			                    // don't run `f` if `g` was called since this timeout was set
			                    // instead calculate how much further in the future your next
			                    // timeout should be scheduled
			                    return void defer(ms - diff);
			                }

			                // else run `f` with the most recently supplied arguments
			                f.apply(null, args);
			            }, delay);
			        };

			        var g = function () {
			            // every time you call this function store the time
			            last = +new Date();
			            // remember what arguments were passed
			            args = Util.slice(arguments);
			            // if there is a pending timeout then do nothing
			            if (to) { return; }
			            defer(ms);
			        };

			        g.clear = function () {
			            clearTimeout(to);
			            to = undefined;
			        };
			        return g;
			    };

			    /*  takes a function (f) and a time (t) in ms. returns a function wrapper
			        which prevents the internal function from being called more than once
			        every t ms. if the function is prevented, returns time til next valid
			        execution, else null.
			    */
			    Util.notAgainForAnother = function (f, t) {
			        if (typeof(f) !== 'function' || typeof(t) !== 'number') {
			            throw new Error("invalid inputs");
			        }
			        var last = null;
			        return function () {
			            var now = +new Date();
			            if (last && now <= last + t) { return t - (now - last); }
			            last = now;
			            f.apply(null, Util.slice(arguments));
			            return null;
			        };
			    };

			    Util.createRandomInteger = function () {
			        return Math.floor(Math.random() * Number.MAX_SAFE_INTEGER);
			    };

			    Util.noop = function () {};

			    /* for wrapping async functions such that they can only be called once */
			    Util.once = function (f, g) {
			        return function () {
			            if (!f) { return; }
			            f.apply(this, Array.prototype.slice.call(arguments));
			            f = g;
			        };
			    };

			    Util.blobToImage = function (blob, cb) {
			        var reader = new FileReader();
			        reader.onloadend = function() {
			            cb(reader.result);
			        };
			        reader.readAsDataURL(blob);
			    };
			    Util.blobURLToImage = function (url, cb) {
			        var xhr = new XMLHttpRequest();
			        xhr.onload = function() {
			            var reader = new FileReader();
			            reader.onloadend = function() {
			                cb(reader.result);
			            };
			            reader.readAsDataURL(xhr.response);
			        };
			        xhr.open('GET', url);
			        xhr.responseType = 'blob';
			        xhr.send();
			    };

			    // Check if an element is a plain object
			    Util.isObject = function (o) {
			        return typeof (o) === "object" &&
			               Object.prototype.toString.call(o) === '[object Object]';
			    };

			    Util.isCircular = function (o) {
			        try {
			            JSON.stringify(o);
			            return false;
			        } catch (e) { return true; }
			    };

			    /*  recursively adds the properties of an object 'b' to 'a'
			        arrays are only shallow copies, so references to the original
			        might still be present. Be mindful if you will modify 'a' in the future */
			    Util.extend = function (a, b) {
			        if (!Util.isObject(a) || !Util.isObject(b)) {
			            return void console.log("Extend only works with 2 objects");
			        }
			        if (Util.isCircular(b)) {
			            return void console.log("Extend doesn't accept circular objects");
			        }
			        for (var k in b) {
			            if (Util.isObject(b[k])) {
			                a[k] = Util.isObject(a[k]) ? a[k] : {};
			                Util.extend(a[k], b[k]);
			                continue;
			            }
			            if (Array.isArray(b[k])) {
			                a[k] = b[k].slice();
			                continue;
			            }
			            a[k] = b[k];
			        }
			    };

			    Util.isChecked = function (el) {
			        // could be nothing...
			        if (!el) { return false; }
			        // check if it's a dom element
			        if (typeof(el.tagName) !== 'undefined') {
			            return Boolean(el.checked);
			        }
			        // sketchy test to see if it's jquery
			        if (typeof(el.prop) === 'function') {
			            return Boolean(el.prop('checked'));
			        }
			        // else just say it's not checked
			        return false;
			    };

			    Util.hexToRGB = function (hex) {
			        var h = hex.replace(/^#/, '');
			        return [
			            parseInt(h.slice(0,2), 16),
			            parseInt(h.slice(2,4), 16),
			            parseInt(h.slice(4,6), 16),
			        ];
			    };
			    Util.rgbToHex = function (rgb) {
			        return `#${rgb.match(/^rgb\((\d+),\s*(\d+),\s*(\d+)\)$/).slice(1).map(n => parseInt(n, 10).toString(16).padStart(2, '0')).join('')}`;
			    };

			    Util.isSmallScreen = function () {
			        return window.innerHeight < 800 || window.innerWidth < 800;
			    };

			    Util.stripTags = function (text) {
			        var div = document.createElement("div");
			        div.innerHTML = text;
			        return div.innerText;
			    };

			    // return an object containing {name, ext}
			    // or {} if the name could not be parsed
			    Util.parseFilename = function (filename) {
			        if (!filename || !filename.trim()) { return {}; }
			        var parsedName =  /^(\.?.+?)(\.[^.]+)?$/.exec(filename) || [];
			        return {
			            name: parsedName[1],
			            ext: parsedName[2],
			        };
			    };

			    // Tell if a file is plain text from its metadata={title, fileType}
			    Util.isPlainTextFile = function (type, name) {
			        // does its type begins with "text/"
			        if (type && type.indexOf("text/") === 0) { return true; }
			        // no type and no file extension -> let's guess it's plain text
			        var parsedName = Util.parseFilename(name);
			        if (!type && name && !parsedName.ext) { return true; }
			        // other exceptions
			        if (type === 'application/x-javascript') { return true; }
			        if (type === 'application/xml') { return true; }
			        return false;
			    };

			    // Tell if a file is spreadsheet from its metadata={title, fileType}
			    Util.isSpreadsheet = function (type, name) {
			        return (type &&
			                    (type === 'application/vnd.oasis.opendocument.spreadsheet' ||
			                    type === 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'))
			                || (name && (name.endsWith('.xlsx') || name.endsWith('.ods')));
			    };
			    Util.isOfficeDoc = function (type, name) {
			        return (type &&
			                    (type === 'application/vnd.oasis.opendocument.text' ||
			                    type === 'application/vnd.openxmlformats-officedocument.wordprocessingml.document'))
			                || (name && (name.endsWith('.docx') || name.endsWith('.odt')));
			    };
			    Util.isPresentation = function (type, name) {
			        return (type &&
			                    (type === 'application/vnd.oasis.opendocument.presentation' ||
			                    type === 'application/vnd.openxmlformats-officedocument.presentationml.presentation'))
			                || (name && (name.endsWith('.pptx') || name.endsWith('.odp')));
			    };

			    Util.isValidURL = function (str) {
			        var pattern = new RegExp('^(https?:\\/\\/)'+ // protocol
			            '((([a-z\\d]([a-z\\d-]*[a-z\\d])*)\\.)+[a-z]{2,}|'+ // domain name
			            '((\\d{1,3}\\.){3}\\d{1,3}))'+ // OR ip (v4) address
			            '(\\:\\d+)?(\\/[-a-z\\d%_.~+]*)*'+ // port and path
			            '(\\?[;&a-z\\d%_.~+=-]*)?'); // query string
			            //'(\\#[-a-z\\d_]*)?$','i'); // fragment locator
			        return !!pattern.test(str);
			    };

			    var emoji_patt = /([\uD800-\uDBFF][\uDC00-\uDFFF])/;
			    var isEmoji = function (str) {
			      return emoji_patt.test(str);
			    };
			    var emojiStringToArray = function (str) {
			      var split = str.split(emoji_patt);
			      var arr = [];
			      for (var i=0; i<split.length; i++) {
			        var char = split[i];
			        if (char !== "") {
			          arr.push(char);
			        }
			      }
			      return arr;
			    };
			    Util.getFirstCharacter = function (str) {
			      if (!str || !str.trim()) { return '?'; }
			      var emojis = emojiStringToArray(str);
			      return isEmoji(emojis[0])? emojis[0]: str[0];
			    };

			    Util.getRandomColor = function (light) {
			        var getColor = function () {
			            if (light) {
			                return Math.floor(Math.random() * 156) + 70;
			            }
			            return Math.floor(Math.random() * 200) + 25;
			        };
			        return '#' + getColor().toString(16) +
			                     getColor().toString(16) +
			                     getColor().toString(16);
			    };

			    Util.checkRestrictedApp = function (app, AppConfig, earlyTypes, plan, loggedIn) {
			        // If this is an early access app, make sure this instance allows them
			        if (Array.isArray(earlyTypes) && earlyTypes.includes(app) && !AppConfig.enableEarlyAccess) {
			            return -2;
			        }

			        var premiumTypes = AppConfig.premiumTypes;
			        // If this is not a premium app, don't disable it
			        if (!Array.isArray(premiumTypes) || !premiumTypes.includes(app)) { return 2; }
			        // This is a premium app
			        // if you're not logged in, disable it
			        if (!loggedIn) { return -1; }
			        // if you're logged in, enable it only if you're a premium user
			        return plan ? 1 : 0;

			    };

			    /*  Chrome 92 dropped support for SharedArrayBuffer in cross-origin contexts
			        where window.crossOriginIsolated is false.

			        Their blog (https://blog.chromium.org/2021/02/restriction-on-sharedarraybuffers.html)
			        isn't clear about why they're doing this, but since it's related to site-isolation
			        it seems they're trying to do vague security things.

			        In any case, there seems to be a workaround where you can still create them
			        by using `new WebAssembly.Memory({shared: true, ...})` instead of `new SharedArrayBuffer`.

			        This seems unreliable, but it's better than not being able to export, since
			        we actively rely on postMessage between iframes and therefore can't afford
			        to opt for full isolation.
			    */
			    var supportsSharedArrayBuffers = function () {
			        try {
			            return Object.prototype.toString.call(new window.WebAssembly.Memory({shared: true, initial: 0, maximum: 0}).buffer) === '[object SharedArrayBuffer]';
			        } catch (err) {
			            console.error(err);
			        }
			        return false;
			    };
			    Util.supportsWasm = function () {
			        return !(typeof(Atomics) === "undefined" || !supportsSharedArrayBuffers() || typeof(WebAssembly) === 'undefined');
			    };

			    //Returns an array of integers in range 0 to (length-1)
			    Util.getKeysArray = function (length) {
			        return [...Array(length).keys()];
			    };

			    Util.getVersionFromUrlArgs = urlArgs => {
			        let arr = /ver=([0-9.]+)(-[0-9]*)?/.exec(urlArgs);
			        let ver = Array.isArray(arr) && arr[1];
			        return ver || undefined;
			    };

			    /** Saferphore copied from the npm package:
			      * https://www.npmjs.com/package/saferphore (MIT license)
			      * because the umd definition doesn't work with rollup build
			      */
			    Util.Saferphore = {
			        create: resourceCount => {
			            var queue = [];
			            var check;
			            var mkRa = function () {
			                var outerCalled = 0;
			                return function (func) {
			                    if (outerCalled++) { throw new Error("returnAfter() called multiple times"); }
			                    var called = 0;
			                    return function () {
			                        if (called++) {
			                            throw new Error("returnAfter wrapped callback called multiple times");
			                        }
			                        if (func) { func.apply(null, arguments); }
			                        resourceCount++;
			                        check();
			                    };
			                };
			            };
			            check = function () {
			                if (resourceCount < 0) { throw new Error("(resourceCount < 0) should never happen"); }
			                if (resourceCount === 0 || queue.length === 0) { return; }
			                resourceCount--;
			                queue.shift()(mkRa());
			            };
			            return {
			                take: function (func) {
			                    queue.push(func);
			                    check();
			                }
			            };
			        }
			    };
			    /* End of code copied from saferphore */

			    const isNumericalExpr = /^(0|[1-9]\d*)$/;
			    const sortKeys = obj => {
			        if (Array.isArray(obj)) {
			            return obj.map(sortKeys);
			        }
			        if (obj instanceof Object) {
			            let numeric = [];
			            let nonNumeric = [];
			            Object.keys(obj).forEach(key => {
			                if (isNumericalExpr.test(key)) {
			                    numeric.push(+key);
			                } else {
			                    nonNumeric.push(key);
			                }
			            });
			            return numeric.sort((a, b) => a - b).concat(nonNumeric.sort()).reduce((result, key) => {
			                result[key] = sortKeys(obj[key]);
			                return result;
			            }, {});
			        }
			        return obj;
			    };

			    // Should have the same behaviour as
			    // https://www.npmjs.com/package/json.sortify when called with one argument
			    Util.sortify = (obj) => {
			        return JSON.stringify(sortKeys(obj));
			    };

			    return Util;
			};

			    if (module.exports) {
			        module.exports = factory(requireNaclUtil());
			    }
			}(typeof(self) !== 'undefined'? self: commonUtil));
		} (commonUtil$1));
		return commonUtil$1.exports;
	}

	var commonSigningKeys = {exports: {}};

	var hasRequiredCommonSigningKeys;

	function requireCommonSigningKeys () {
		if (hasRequiredCommonSigningKeys) return commonSigningKeys.exports;
		hasRequiredCommonSigningKeys = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(function () {
			var factory = function () {
			    var Keys = {};

			    var unescape = function (s) {
			        return s.replace(/-/g, '/');
			    };

			/*  Parse the new format of "Signing Public Keys".
			    If anything about the input is found to be invalid, return;
			    this will fall back to the old parsing method


			*/
			    var parseNewUser = function (userString) {
			        if (!/^\[.*?@.*\]$/.test(userString)) { return; }
			        var temp = userString.slice(1, -1);
			        var domain, username, pubkey;

			        temp = temp
			        .replace(/\/([a-zA-Z0-9+-]{43}=)$/, function (all, k) {
			            pubkey = unescape(k);
			            return '';
			        });
			        if (!pubkey) { return; }

			        var index = temp.lastIndexOf('@');
			        if (index < 1) { return; }

			        domain = temp.slice(index + 1);
			        username = temp.slice(0, index);

			        return {
			            domain: domain,
			            user: username,
			            pubkey: pubkey
			        };
			    };

			    var isValidUser = function (parsed) {
			        if (!parsed) { return; }
			        if (!(parsed.domain && parsed.user && parsed.pubkey)) { return; }
			        return true;
			    };

			    Keys.parseUser = function (user) {
			        var parsed = parseNewUser(user);
			        if (isValidUser(parsed)) { return parsed; }

			        var domain, username, pubkey;
			        user.replace(/^https*:\/\/([^\/]+)\/user\/#\/1\/([^\/]+)\/([a-zA-Z0-9+-]{43}=)$/,
			                        function (a, d, u, k) {
			            domain = d;
			            username = u;
			            pubkey = unescape(k);
			            return '';
			        });
			        if (!domain) { throw new Error("Could not parse user id [" + user + "]"); }
			        return {
			            domain: domain,
			            user: username,
			            pubkey: pubkey
			        };
			    };

			/*

			0. usernames may contain spaces or many other wacky characters, so enclose the whole thing in square braces so we know its boundaries. If the formatted string does not include these we know it is either a _v1 public key string_ or _an incomplete string_. Start parsing by removing them.
			1. public keys should have a fixed length, so slice them off of the end of the string.
			2. domains cannot include `@`, so find the last occurence of it in the signing key and slice everything thereafter.
			3. the username is everything before the `@`.

			*/
			    Keys.serialize = function (origin, username, pubkey) {
			        return '[' +
			            username +
			            '@' +
			            origin.replace(/https*:\/\//, '') +
			            '/' +
			            pubkey.replace(/\//g, '-') +
			        ']';
			        // return origin + '/user/#/1/' + username + '/' + pubkey.replace(/\//g, '-');
			    };

			    Keys.canonicalize = function (input) {
			        if (typeof(input) !== 'string') { return; }
			        // key is already in simple form. ensure that it is an 'unsafeKey'
			        if (input.length === 44) {
			            return unescape(input);
			        }
			        try {
			            return Keys.parseUser(input).pubkey;
			        } catch (err) {
			            return;
			        }
			    };

			    return Keys;
			};

			    if (module.exports) {
			        module.exports = factory();
			    }
			}());
		} (commonSigningKeys));
		return commonSigningKeys.exports;
	}

	var hasRequiredCommonHash;

	function requireCommonHash () {
		if (hasRequiredCommonHash) return commonHash.exports;
		hasRequiredCommonHash = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(function (window) {
			var factory = function (Util, Crypto, Keys, Nacl) {
			    var Hash = window.CryptPad_Hash = {};

			    var uint8ArrayToHex = Util.uint8ArrayToHex;
			    var hexToBase64 = Util.hexToBase64;
			    var base64ToHex = Util.base64ToHex;
			    Hash.encodeBase64 = Util.encodeBase64;
			    Hash.decodeBase64 = Util.decodeBase64;

			    // This implementation must match that on the server
			    // it's used for a checksum
			    Hash.hashChannelList = function (list) {
			        return Util.encodeBase64(Nacl.hash(Util
			            .decodeUTF8(JSON.stringify(list))));
			    };

			    Hash.generateSignPair = function () {
			        var ed = Nacl.sign.keyPair();
			        var makeSafe = function (key) {
			            return Crypto.b64RemoveSlashes(key).replace(/=+$/g, '');
			        };
			        return {
			            validateKey: Hash.encodeBase64(ed.publicKey),
			            signKey: Hash.encodeBase64(ed.secretKey),
			            safeValidateKey: makeSafe(Hash.encodeBase64(ed.publicKey)),
			            safeSignKey: makeSafe(Hash.encodeBase64(ed.secretKey)),
			        };
			    };

			    Hash.getSignPublicFromPrivate = function (edPrivateSafeStr) {
			        var edPrivateStr = Crypto.b64AddSlashes(edPrivateSafeStr);
			        var privateKey = Util.decodeBase64(edPrivateStr);
			        var keyPair = Nacl.sign.keyPair.fromSecretKey(privateKey);
			        return Util.encodeBase64(keyPair.publicKey);
			    };
			    Hash.getCurvePublicFromPrivate = function (curvePrivateSafeStr) {
			        var curvePrivateStr = Crypto.b64AddSlashes(curvePrivateSafeStr);
			        var privateKey = Util.decodeBase64(curvePrivateStr);
			        var keyPair = Nacl.box.keyPair.fromSecretKey(privateKey);
			        return Util.encodeBase64(keyPair.publicKey);
			    };

			    var getEditHashFromKeys = Hash.getEditHashFromKeys = function (secret) {
			        var version = secret.version;
			        var data = secret.keys;
			        if (version === 0) {
			            return secret.channel + secret.key;
			        }
			        if (version === 1) {
			            if (!data.editKeyStr) { return; }
			            return '/1/edit/' + hexToBase64(secret.channel) +
			                   '/' + Crypto.b64RemoveSlashes(data.editKeyStr) + '/';
			        }
			        if (version === 2) {
			            if (!data.editKeyStr) { return; }
			            var pass = secret.password ? 'p/' : '';
			            return '/2/' + secret.type + '/edit/' + Crypto.b64RemoveSlashes(data.editKeyStr) + '/' + pass;
			        }
			    };
			    var getViewHashFromKeys = Hash.getViewHashFromKeys = function (secret) {
			        var version = secret.version;
			        var data = secret.keys;
			        if (version === 0) { return; }
			        if (version === 1) {
			            if (!data.viewKeyStr) { return; }
			            return '/1/view/' + hexToBase64(secret.channel) +
			                   '/'+Crypto.b64RemoveSlashes(data.viewKeyStr)+'/';
			        }
			        if (version === 2) {
			            if (!data.viewKeyStr) { return; }
			            var pass = secret.password ? 'p/' : '';
			            return '/2/' + secret.type + '/view/' + Crypto.b64RemoveSlashes(data.viewKeyStr) + '/' + pass;
			        }
			    };

			    Hash.getHiddenHashFromKeys = function (type, secret, opts) {
			        opts = opts || {};
			        var canEdit = (secret.keys && secret.keys.editKeyStr) || secret.key;
			        var mode = (!opts.view && canEdit) ? 'edit/' : 'view/';
			        var pass = secret.password ? 'p/' : '';

			        if (secret.keys && secret.keys.fileKeyStr) { mode = ''; }

			        var hash =  '/3/' + type + '/' + mode + secret.channel + '/' + pass;
			        var hashData = Hash.parseTypeHash(type, hash);
			        if (hashData && hashData.getHash) {
			            return hashData.getHash(opts || {});
			        }
			        return hash;
			    };

			    var getFileHashFromKeys = Hash.getFileHashFromKeys = function (secret) {
			        var version = secret.version;
			        var data = secret.keys;
			        if (version === 0) { return; }
			        if (version === 1) {
			            return '/1/' + hexToBase64(secret.channel) + '/' +
			                   Crypto.b64RemoveSlashes(data.fileKeyStr) + '/';
			        }
			        if (version === 2) {
			            if (!data.fileKeyStr) { return; }
			            var pass = secret.password ? 'p/' : '';
			            return '/2/' + secret.type + '/' + Crypto.b64RemoveSlashes(data.fileKeyStr) + '/' + pass;
			        }
			    };

			    Hash.getPublicSigningKeyString = Keys.serialize;

			    var fixDuplicateSlashes = function (s) {
			        return s.replace(/\/+/g, '/');
			    };

			    Hash.ephemeralChannelLength = 34;
			    Hash.createChannelId = function (ephemeral) {
			        var id = uint8ArrayToHex(Crypto.Nacl.randomBytes(ephemeral? 17: 16));
			        if ([32, 34].indexOf(id.length) === -1 || /[^a-f0-9]/.test(id)) {
			            throw new Error('channel ids must consist of 32 hex characters');
			        }
			        return id;
			    };

			    /*  Given a base64-encoded public key, deterministically derive a channel id
			        Used for support mailboxes
			    */
			    Hash.getChannelIdFromKey = function (publicKey) {
			        if (!publicKey) { return; }
			        return uint8ArrayToHex(Hash.decodeBase64(publicKey).subarray(0,16));
			    };

			    /*  Given a base64-encoded asymmetric private key
			        derive the corresponding public key
			    */
			    Hash.getBoxPublicFromSecret = function (priv) {
			        if (!priv) { return; }
			        var u8_priv = Hash.decodeBase64(priv);
			        var pair = Nacl.box.keyPair.fromSecretKey(u8_priv);
			        return Hash.encodeBase64(pair.publicKey);
			    };

			    /*  Given a base64-encoded private key and public key
			        check that the keys are part of a valid keypair
			    */
			    Hash.checkBoxKeyPair = function (priv, pub) {
			        if (!pub || !priv) { return false; }
			        var u8_priv = Hash.decodeBase64(priv);
			        var pair = Nacl.box.keyPair.fromSecretKey(u8_priv);
			        return pub === Hash.encodeBase64(pair.publicKey);
			    };

			    Hash.createRandomHash = function (type, password) {
			        var cryptor;
			        if (type === 'file') {
			            cryptor = Crypto.createFileCryptor2(void 0, password);
			            return getFileHashFromKeys({
			                password: Boolean(password),
			                version: 2,
			                type: type,
			                keys: cryptor
			            });
			        }
			        cryptor = Crypto.createEditCryptor2(void 0, void 0, password);
			        return getEditHashFromKeys({
			            password: Boolean(password),
			            version: 2,
			            type: type,
			            keys: cryptor
			        });
			    };

			/*
			Version 0
			    /pad/#67b8385b07352be53e40746d2be6ccd7XAYSuJYYqa9NfmInyHci7LNy
			Version 1: Add support for read-only access
			    /code/#/1/edit/3Ujt4F2Sjnjbis6CoYWpoQ/usn4+9CqVja8Q7RZOGTfRgqI
			Version 2: Add support for password-protection
			    /code/#/2/code/edit/u5ACvxAYmhvG0FtrNn9FJQcf/p/
			Version 3: Safe links
			    /code/#/3/code/edit/f0d8055aa640a97e7fd25020ca4e93b3/
			Version 4: Data URL when not a realtime link yet (new pad or "static" app)
			    /login/#/4/login/newpad=eyJocmVmIjoiaHR0cDovL2xvY2FsaG9zdDozMDAwL2NvZGUvIy8yL2NvZGUvZWRpdC91NUFDdnhBWW1odkcwRnRyTm45RklRY2YvIn0%3D/
			    /drive/#/4/drive/login=e30%3D/
			*/

			    var getLoginOpts = function (hashArr) {
			        var k;
			        // Check if we have a ownerKey for this pad
			        hashArr.some(function (data) {
			            if (/^login=/.test(data)) {
			                k = data.slice(6);
			                return true;
			            }
			        });
			        return k || '';
			    };
			    var getNewPadOpts = function (hashArr) {
			        var k;
			        // Check if we have a ownerKey for this pad
			        hashArr.some(function (data) {
			            if (/^newpad=/.test(data)) {
			                k = data.slice(7);
			                return true;
			            }
			        });
			        return k || '';
			    };
			    var getVersionHash = function (hashArr) {
			        var k;
			        // Check if we have a ownerKey for this pad
			        hashArr.some(function (data) {
			            if (/^hash=/.test(data)) {
			                k = data.slice(5);
			                return true;
			            }
			        });
			        return k ? Crypto.b64AddSlashes(k) : '';
			    };
			    var getAuditorKey = function (hashArr) {
			        var k;
			        // Check if we have a ownerKey for this pad
			        hashArr.some(function (data) {
			            if (/^auditor=/.test(data)) {
			                k = data.slice(8);
			                return true;
			            }
			        });
			        return k ? Crypto.b64AddSlashes(k) : '';
			    };
			    var getOwnerKey = function (hashArr) {
			        var k;
			        // Check if we have a ownerKey for this pad
			        hashArr.some(function (data) {
			            if (data.length === 86) {
			                k = data;
			                return true;
			            }
			        });
			        return k;
			    };
			    var parseTypeHash = Hash.parseTypeHash = function (type, hash) {
			        if (!hash) { return; }
			        var options = [];
			        var parsed = {};
			        var hashArr = fixDuplicateSlashes(hash).split('/');

			        var addOptions = function () {
			            parsed.password = options.indexOf('p') !== -1;
			            parsed.present = options.indexOf('present') !== -1;
			            parsed.embed = options.indexOf('embed') !== -1;
			            parsed.versionHash = getVersionHash(options);
			            parsed.auditorKey = getAuditorKey(options);
			            parsed.newPadOpts = getNewPadOpts(options);
			            parsed.loginOpts = getLoginOpts(options);
			            parsed.ownerKey = getOwnerKey(options);
			        };

			        // Version 4: only login or newpad options, same for all the apps
			        if (hashArr[1] && hashArr[1] === '4') {
			            parsed.getHash = function (opts) {
			                if (!opts || !Object.keys(opts).length) { return ''; }
			                var hash = '/4/' + type + '/';
			                if (opts.newPadOpts) { hash += 'newpad=' + opts.newPadOpts + '/'; }
			                if (opts.loginOpts) { hash += 'login=' + opts.loginOpts + '/'; }
			                return hash;
			            };
			            parsed.getOptions = function () {
			                var options = {};
			                if (parsed.newPadOpts) { options.newPadOpts = parsed.newPadOpts; }
			                if (parsed.loginOpts) { options.loginOpts = parsed.loginOpts; }
			                return options;
			            };

			            parsed.version = 4;
			            parsed.app = hashArr[2];
			            options = hashArr.slice(3);
			            addOptions();

			            return parsed;
			        }

			        // The other versions depends on the type
			        if (['media', 'file', 'user', 'invite'].indexOf(type) === -1) {
			            parsed.type = 'pad';
			            parsed.getHash = function () {
			                return hash;
			            };
			            parsed.getOptions = function () {
			                return {
			                    embed: parsed.embed,
			                    present: parsed.present,
			                    ownerKey: parsed.ownerKey,
			                    versionHash: parsed.versionHash,
			                    auditorKey: parsed.auditorKey,
			                    newPadOpts: parsed.newPadOpts,
			                    loginOpts: parsed.loginOpts,
			                    password: parsed.password
			                };
			            };

			            if (hash.slice(0,1) !== '/' && hash.length >= 56) { // Version 0
			                // Old hash
			                parsed.channel = hash.slice(0, 32);
			                parsed.key = hash.slice(32, 56);
			                parsed.version = 0;
			                return parsed;
			            }

			            // Version >= 1: more hash options
			            parsed.getHash = function (opts) {
			                var hash = hashArr.slice(0, 5).join('/') + '/';
			                var owner = typeof(opts.ownerKey) !== "undefined" ? opts.ownerKey : parsed.ownerKey;
			                if (owner) { hash += owner + '/'; }
			                if (parsed.password || opts.password) { hash += 'p/'; }
			                if (opts.embed) { hash += 'embed/'; }
			                if (opts.present) { hash += 'present/'; }
			                var versionHash = typeof(opts.versionHash) !== "undefined" ? opts.versionHash : parsed.versionHash;
			                if (versionHash) {
			                    hash += 'hash=' + Crypto.b64RemoveSlashes(versionHash) + '/';
			                }
			                var auditorKey = typeof(opts.auditorKey) !== "undefined" ? opts.auditorKey : parsed.auditorKey;
			                if (auditorKey) {
			                    hash += 'auditor=' + Crypto.b64RemoveSlashes(auditorKey) + '/';
			                }
			                if (opts.newPadOpts) { hash += 'newpad=' + opts.newPadOpts + '/'; }
			                if (opts.loginOpts) { hash += 'login=' + opts.loginOpts + '/'; }
			                return hash;
			            };

			            if (hashArr[1] && hashArr[1] === '1') { // Version 1
			                parsed.version = 1;
			                parsed.mode = hashArr[2];
			                parsed.channel = hashArr[3];
			                parsed.key = Crypto.b64AddSlashes(hashArr[4]);

			                options = hashArr.slice(5);
			                addOptions();

			                return parsed;
			            }
			            if (hashArr[1] && hashArr[1] === '2') { // Version 2
			                parsed.version = 2;
			                parsed.app = hashArr[2];
			                parsed.mode = hashArr[3];
			                parsed.key = hashArr[4];

			                options = hashArr.slice(5);
			                addOptions();

			                return parsed;
			            }
			            if (hashArr[1] && hashArr[1] === '3') { // Version 3: hidden hash
			                parsed.version = 3;
			                parsed.app = hashArr[2];
			                parsed.mode = hashArr[3];
			                parsed.channel = hashArr[4];

			                options = hashArr.slice(5);
			                addOptions();

			                return parsed;
			            }
			            return parsed;
			        }
			        parsed.getHash = function () { return hashArr.join('/'); };
			        if (['media', 'file'].indexOf(type) !== -1) {
			            parsed.type = 'file';

			            parsed.getOptions = function () {
			                return {
			                    embed: parsed.embed,
			                    present: parsed.present,
			                    ownerKey: parsed.ownerKey,
			                    newPadOpts: parsed.newPadOpts,
			                    loginOpts: parsed.loginOpts,
			                    password: parsed.password
			                };
			            };

			            parsed.getHash = function (opts) {
			                var hash = hashArr.slice(0, 4).join('/') + '/';
			                var owner = typeof(opts.ownerKey) !== "undefined" ? opts.ownerKey : parsed.ownerKey;
			                if (owner) { hash += owner + '/'; }
			                if (parsed.password || opts.password) { hash += 'p/'; }
			                if (opts.embed) { hash += 'embed/'; }
			                if (opts.present) { hash += 'present/'; }
			                if (opts.newPadOpts) { hash += 'newpad=' + opts.newPadOpts + '/'; }
			                if (opts.loginOpts) { hash += 'login=' + opts.loginOpts + '/'; }
			                return hash;
			            };

			            if (hashArr[1] && hashArr[1] === '1') {
			                parsed.version = 1;
			                parsed.channel = hashArr[2].replace(/-/g, '/');
			                parsed.key = hashArr[3].replace(/-/g, '/');
			                options = hashArr.slice(4);
			                addOptions();
			                return parsed;
			            }

			            if (hashArr[1] && hashArr[1] === '2') { // Version 2
			                parsed.version = 2;
			                parsed.app = hashArr[2];
			                parsed.key = hashArr[3];

			                options = hashArr.slice(4);
			                addOptions();

			                return parsed;
			            }

			            if (hashArr[1] && hashArr[1] === '3') { // Version 3: hidden hash
			                parsed.version = 3;
			                parsed.app = hashArr[2];
			                parsed.channel = hashArr[3];

			                options = hashArr.slice(4);
			                addOptions();

			                return parsed;
			            }
			            return parsed;
			        }
			        if (['user'].indexOf(type) !== -1) {
			            parsed.type = 'user';
			            if (hashArr[1] && hashArr[1] === '1') {
			                parsed.version = 1;
			                parsed.user = hashArr[2];
			                parsed.pubkey = hashArr[3].replace(/-/g, '/');
			                return parsed;
			            }
			            return parsed;
			        }
			        if (['invite'].indexOf(type) !== -1) {
			            parsed.type = 'invite';
			            if (hashArr[1] && hashArr[1] === '2') {
			                parsed.version = 2;
			                parsed.app = hashArr[2];
			                parsed.mode = hashArr[3];
			                parsed.key = hashArr[4];

			                options = hashArr.slice(5);
			                parsed.password = options.indexOf('p') !== -1;
			                return parsed;
			            }
			            return parsed;
			        }
			        return;
			    };
			    var parsePadUrl = Hash.parsePadUrl = function (href) {
			        var patt = /^https*:\/\/([^\/]*)\/(.*?)\//i;

			        var ret = {};

			        if (!href) { return ret; }
			        if (href.slice(-1) !== '/' && href.slice(-1) !== '#') { href += '/'; }
			        href = href.replace(/\/\?[^#]+#/, '/#');

			        var idx;

			        // When we start without a hash, use version 4 links to add login or newpad options
			        var getHash = function (opts) {
			            if (!opts || !Object.keys(opts).length) { return ''; }
			            var hash = '/4/' + ret.type + '/';
			            if (opts.newPadOpts) { hash += 'newpad=' + opts.newPadOpts + '/'; }
			            if (opts.loginOpts) { hash += 'login=' + opts.loginOpts + '/'; }
			            return hash;
			        };
			        ret.getUrl = function (options) {
			            options = options || {};
			            var url = '/';
			            if (!ret.type) { return url; }
			            url += ret.type + '/';
			            // New pad with options: append the options to the hash
			            if (!ret.hashData && options && Object.keys(options).length) {
			                return url + '#' + getHash(options);
			            }
			            if (!ret.hashData) { return url; }
			            //if (ret.hashData.version === 0) { return url + '#' + ret.hash; }
			            //if (ret.hashData.type !== 'pad') { return url + '#' + ret.hash; }
			            var hash = ret.hashData.getHash(options);
			            url += '#' + hash;
			            return url;
			        };
			        ret.getOptions = function () {
			            if (!ret.hashData || !ret.hashData.getOptions) { return {}; }
			            return ret.hashData.getOptions();
			        };

			        if (!/^https*:\/\//.test(href)) {
			            // If it doesn't start with http(s), it should be a relative href
			            if (!/^\/($|[^\/])/.test(href)) { return ret; }
			            idx = href.indexOf('/#');
			            ret.type = href.slice(1, idx);
			            if (idx === -1) { return ret; }
			            ret.hash = href.slice(idx + 2);
			            ret.hashData = parseTypeHash(ret.type, ret.hash);
			            return ret;
			        }

			        href.replace(patt, function (a, domain, type) {
			            ret.domain = domain;
			            ret.type = type;
			            return '';
			        });
			        idx = href.indexOf('/#');
			        if (idx === -1) { return ret; }
			        ret.hash = href.slice(idx + 2);
			        ret.hashData = parseTypeHash(ret.type, ret.hash);
			        return ret;
			    };

			    Hash.hashToHref = function (hash, type) {
			        return '/' + type + '/#' + hash;
			    };
			    Hash.hrefToHash = function (href) {
			        var parsed = Hash.parsePadUrl(href);
			        return parsed.hash;
			    };

			    Hash.getRelativeHref = function (href) {
			        if (!href) { return; }
			        if (href.indexOf('#') === -1) { return; }
			        var parsed = parsePadUrl(href);
			        return '/' + parsed.type + '/#' + parsed.hash;
			    };

			    /*
			     * Returns all needed keys for a realtime channel
			     * - no argument: use the URL hash or create one if it doesn't exist
			     * - secretHash provided: use secretHash to find the keys
			     */
			    Hash.getSecrets = function (type, secretHash, password) {
			        var secret = {};
			        var generate = function () {
			            secret.keys = Crypto.createEditCryptor2(void 0, void 0, password);
			            secret.channel = base64ToHex(secret.keys.chanId);
			            secret.version = 2;
			            secret.type = type;
			        };
			        if (!secretHash) {
			            generate();
			            return secret;
			        } else {
			            var parsed;
			            var hash;
			            if (secretHash) {
			                if (!type) { throw new Error("getSecrets with a hash requires a type parameter"); }
			                parsed = parseTypeHash(type, secretHash);
			                hash = secretHash;
			            }
			            if (hash.length === 0) {
			                generate();
			                return secret;
			            }
			            // old hash system : #{hexChanKey}{cryptKey}
			            // new hash system : #/{hashVersion}/{b64ChanKey}/{cryptKey}
			            if (parsed.version === 0) {
			                // Old hash
			                secret.channel = parsed.channel;
			                secret.key = parsed.key;
			                secret.version = 0;
			            } else if (parsed.version === 1) {
			                // New hash
			                secret.version = 1;
			                if (parsed.type === "pad") {
			                    secret.channel = base64ToHex(parsed.channel);
			                    if (parsed.mode === 'edit') {
			                        secret.keys = Crypto.createEditCryptor(parsed.key);
			                        secret.key = secret.keys.editKeyStr;
			                        if (secret.channel.length !== 32 || secret.key.length !== 24) {
			                            throw new Error("The channel key and/or the encryption key is invalid");
			                        }
			                    }
			                    else if (parsed.mode === 'view') {
			                        secret.keys = Crypto.createViewCryptor(parsed.key);
			                        if (secret.channel.length !== 32) {
			                            throw new Error("The channel key is invalid");
			                        }
			                    }
			                } else if (parsed.type === "file") {
			                    secret.channel = base64ToHex(parsed.channel);
			                    secret.keys = {
			                        fileKeyStr: parsed.key,
			                        cryptKey: Util.decodeBase64(parsed.key)
			                    };
			                } else if (parsed.type === "user") {
			                    throw new Error("User hashes can't be opened (yet)");
			                }
			            } else if (parsed.version === 2) {
			                // New hash
			                secret.version = 2;
			                secret.type = type;
			                secret.password = password;
			                if (parsed.type === "pad") {
			                    if (parsed.mode === 'edit') {
			                        secret.keys = Crypto.createEditCryptor2(parsed.key, void 0, password);
			                        secret.channel = base64ToHex(secret.keys.chanId);
			                        secret.key = secret.keys.editKeyStr;
			                        if (secret.channel.length !== 32 || secret.key.length !== 24) {
			                            throw new Error("The channel key and/or the encryption key is invalid");
			                        }
			                    }
			                    else if (parsed.mode === 'view') {
			                        secret.keys = Crypto.createViewCryptor2(parsed.key, password);
			                        secret.channel = base64ToHex(secret.keys.chanId);
			                        if (secret.channel.length !== 32) {
			                            throw new Error("The channel key is invalid");
			                        }
			                    }
			                } else if (parsed.type === "file") {
			                    secret.keys = Crypto.createFileCryptor2(parsed.key, password);
			                    secret.channel = base64ToHex(secret.keys.chanId);
			                    secret.key = secret.keys.fileKeyStr;
			                    if (secret.channel.length !== 48 || secret.key.length !== 24) {
			                        throw new Error("The channel key and/or the encryption key is invalid");
			                    }
			                } else if (parsed.type === "user") {
			                    throw new Error("User hashes can't be opened (yet)");
			                }
			            }
			        }
			        return secret;
			    };

			    Hash.getHashes = function (secret) {
			        var hashes = {};
			        secret = JSON.parse(JSON.stringify(secret));

			        if (!secret.keys && !secret.key) {
			            return hashes;
			        } else if (!secret.keys) {
			            secret.keys = {};
			        }

			        if (secret.keys.editKeyStr || (secret.version === 0 && secret.key)) {
			            hashes.editHash = getEditHashFromKeys(secret);
			        }
			        if (secret.keys.viewKeyStr) {
			            hashes.viewHash = getViewHashFromKeys(secret);
			        }
			        if (secret.keys.fileKeyStr) {
			            hashes.fileHash = getFileHashFromKeys(secret);
			        }
			        return hashes;
			    };

			    Hash.getFormData = function (secret, hash, password) {
			        secret = secret || Hash.getSecrets('form', hash, password);
			        var keys = secret && secret.keys;
			        var secondary = keys && keys.secondaryKey;
			        if (!secondary) { return; }
			        var curvePair = Nacl.box.keyPair.fromSecretKey(Util.decodeUTF8(secondary).slice(0,32));
			        var ret = {};
			        ret.form_public = Util.encodeBase64(curvePair.publicKey);
			        var privateKey = ret.form_private = Util.encodeBase64(curvePair.secretKey);

			        var auditorHash = Hash.getViewHashFromKeys({
			            version: 1,
			            channel: secret.channel,
			            keys: { viewKeyStr: Util.encodeBase64(keys.cryptKey) }
			        });
			        var _parsed = Hash.parseTypeHash('pad', auditorHash);
			        ret.form_auditorHash = _parsed.getHash({auditorKey: privateKey});

			        return ret;
			    };

			    // STORAGE
			    Hash.hrefToHexChannelId = function (href, password) {
			        var parsed = Hash.parsePadUrl(href);
			        if (!parsed || !parsed.hash) { return; }
			        var secret = Hash.getSecrets(parsed.type, parsed.hash, password);
			        return secret.channel;
			    };

			    Hash.getBlobPathFromHex = function (id) {
			        return '/blob/' + id.slice(0,2) + '/' + id;
			    };

			    Hash.serializeHash = function (hash) {
			        if (hash && hash.slice(-1) !== "/") { hash += "/"; }
			        return hash;
			    };

			    Hash.createInviteUrl = function (curvePublic, channel) {
			        channel = channel || Hash.createChannelId();
			        return window.location.origin + '/invite/#/1/' + channel +
			            '/' + curvePublic.replace(/\//g, '-') + '/';
			    };

			    Hash.isValidChannel = function (channelId) {
			        return /^[a-zA-Z0-9]{32,48}$/.test(channelId);
			    };

			    Hash.isValidHref = function (href) {
			        // Non-empty href?
			        if (!href) { return; }
			        var parsed = Hash.parsePadUrl(href);
			        // Can be parsed?
			        if (!parsed) { return; }
			        // Link to a CryptPad app?
			        if (!parsed.type) { return; }
			        // Valid hash?
			        if (parsed.hash) {
			            if (!parsed.hashData) { return; }
			            // Version should be a number
			            if (typeof(parsed.hashData.version) === "undefined") { return; }
			            // pads and files should have a base64 (or hex) key
			            if (parsed.hashData.type === 'pad' || parsed.hashData.type === 'file') {
			                if (!parsed.hashData.key && !parsed.hashData.channel) { return; }
			                if (parsed.hashData.key && !/^[a-zA-Z0-9+-/=]+$/.test(parsed.hashData.key)) { return; }
			            }
			        }
			        return parsed;
			    };

			    Hash.decodeDataOptions = function (opts) {
			        var b64 = decodeURIComponent(opts);
			        var str = Util.encodeUTF8(Util.decodeBase64(b64));
			        return Util.tryParse(str) || {};
			    };
			    Hash.encodeDataOptions = function (opts) {
			        var str = JSON.stringify(opts);
			        var b64 = Util.encodeBase64(Util.decodeUTF8(str));
			        return encodeURIComponent(b64);
			    };
			    Hash.getNewPadURL = function (href, opts) {
			        var parsed = Hash.parsePadUrl(href);
			        var options = parsed.getOptions();
			        options.newPadOpts = Hash.encodeDataOptions(opts);
			        return parsed.getUrl(options);
			    };
			    Hash.getLoginURL = function (href, opts) {
			        var parsed = Hash.parsePadUrl(href);
			        var options = parsed.getOptions();
			        options.loginOpts = Hash.encodeDataOptions(opts);
			        return parsed.getUrl(options);
			    };

			    return Hash;
			};

			    if (module.exports) {
			        module.exports = factory(
			            requireCommonUtil(),
			            requireCrypto(),
			            requireCommonSigningKeys(),
			            requireNaclFast()
			        );
			    }
			}(typeof(window) !== 'undefined'? window : {}));
		} (commonHash));
		return commonHash.exports;
	}

	var commonHashExports = requireCommonHash();
	var Hash = /*@__PURE__*/getDefaultExportFromCjs(commonHashExports);

	var commonConstants = {exports: {}};

	var hasRequiredCommonConstants;

	function requireCommonConstants () {
		if (hasRequiredCommonConstants) return commonConstants.exports;
		hasRequiredCommonConstants = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = function (AppConfig = {}) {
			    return {
			        setCustomize: data => {
			            AppConfig = data.AppConfig;
			        },

			        // localStorage
			        userHashKey: 'User_hash',
			        userNameKey: 'User_name',
			        blockHashKey: 'Block_hash',
			        fileHashKey: 'FS_hash',
			        sessionJWT: 'Session_JWT',
			        ssoSeed: 'SSO_seed',

			        // Store
			        displayNameKey: 'cryptpad.username',
			        oldStorageKey: 'CryptPad_RECENTPADS',
			        storageKey: 'filesData',
			        tokenKey: 'loginToken',
			        prefersDriveRedirectKey: 'prefersDriveRedirect',
			        isPremiumKey: 'isPremiumUser',
			        displayPadCreationScreen: 'displayPadCreationScreen',
			        deprecatedKey: 'deprecated',
			        MAX_TEAMS_SLOTS: AppConfig.maxTeamsSlots || 5,
			        MAX_TEAMS_OWNED: AppConfig.maxOwnedTeams || 5,
			        MAX_PREMIUM_TEAMS_SLOTS: Math.max(AppConfig.maxTeamsSlots || 0, AppConfig.maxPremiumTeamsSlots || 0) || 5,
			        MAX_PREMIUM_TEAMS_OWNED: Math.max(AppConfig.maxOwnedTeams || 0, AppConfig.maxPremiumTeamsOwned || 0) || 5,
			        // Apps
			        criticalApps: ['profile', 'settings', 'debug', 'admin', 'support', 'notifications', 'calendar', 'moderation'],
			        earlyAccessApps: []
			    };
			};

			if (module.exports) {
			    module.exports = factory(undefined);
			}
			})();
		} (commonConstants));
		return commonConstants.exports;
	}

	var commonConstantsExports = requireCommonConstants();
	var Constants = /*@__PURE__*/getDefaultExportFromCjs(commonConstantsExports);

	var networkConfig = {exports: {}};

	var hasRequiredNetworkConfig;

	function requireNetworkConfig () {
		if (hasRequiredNetworkConfig) return networkConfig.exports;
		hasRequiredNetworkConfig = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = (ApiConfig = {}) => {
			    var Config = {};

			    Config.setCustomize = data => {
			        ApiConfig = data.ApiConfig;
			    };

			    Config.getWebsocketURL = function (origin) {
			        var path = ApiConfig.websocketPath || '/cryptpad_websocket';
			        if (/^ws{1,2}:\/\//.test(path)) { return path; }

			        var l = new URL(origin || globalThis?.location?.href || ApiConfig.httpUnsafeOrigin);
			        if (origin) {
			            l.href = origin;
			        }
			        var protocol = l.protocol.replace(/http/, 'ws');
			        var host = l.host;
			        var url = protocol + '//' + host + path;

			        return url;
			    };

			    return Config;
			};

			if (module.exports) {
			    module.exports = factory();
			}

			})();
		} (networkConfig));
		return networkConfig.exports;
	}

	var networkConfigExports = requireNetworkConfig();
	var NetworkConfig = /*@__PURE__*/getDefaultExportFromCjs(networkConfigExports);

	var pinpad = {exports: {}};

	var rpc = {exports: {}};

	var hasRequiredRpc;

	function requireRpc () {
		if (hasRequiredRpc) return rpc.exports;
		hasRequiredRpc = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(function () {
			var factory = function (Util, Nacl) {
			    // we will send messages with a unique id for each RPC
			    // that id is returned with each response, indicating which call it was in response to
			    var uid = Util.uid;

			    // safely parse json messages, because they might cause parse errors
			    var tryParse = Util.tryParse;

			    // we will sign various message with our edPrivate keys
			    // this handles that in a generic way
			    var signMsg = function (data, signKey) {
			        var buffer = Util.decodeUTF8(JSON.stringify(data));
			        return Util.encodeBase64(Nacl.sign.detached(buffer, signKey));
			    };

			    // sendMsg takes a pre-formed message, does a little validation
			    // adds a transaction id to the message and stores its callback
			    // and finally sends it off to the historyKeeper, which delegates its
			    // processing to the RPC submodule
			    var sendMsg = function (ctx, data, cb) {
			        if (typeof(cb) !== 'function') { throw new Error('expected callback'); }

			        var network = ctx.network;
			        var hkn = network.historyKeeper;
			        if (typeof(hkn) !== 'string') { return void cb("NO_HISTORY_KEEPER"); }

			        var txid = uid();

			        var pending = ctx.pending[txid] = function (err, response) {
			            cb(err, response);
			        };
			        pending.data = data;
			        pending.called = 0;

			        return network.sendto(hkn, JSON.stringify([txid, data]));
			    };

			    var matchesAnon = function (ctx, txid) {
			        if (!ctx.anon) { return false; }
			        if (typeof(ctx.anon.pending[txid]) !== 'function') { return false; }
			        return true;
			    };

			    var handleAnon = function (ctx /* anon_ctx */, txid, body /* parsed messages without txid */) {
			        // if anon is handling it we know there's a pending callback
			        var pending = ctx.pending[txid];
			        if (body[0] === 'ERROR') { pending(body[1]); }
			        else { pending(void 0, body.slice(1)); }
			        delete ctx.pending[txid];
			    };

			    var onMsg = function (ctx /* network context */, msg /* string message */) {
			        if (typeof(msg) !== 'string') {
			            console.error("received non-string message [%s]", msg);
			        }

			        var parsed = tryParse(msg);
			        if (!parsed) {
			            return void console.error(new Error('could not parse message: %s', msg));
			        }

			        // RPC messages are always arrays.
			        if (!Array.isArray(parsed)) { return; }
			        // ignore FULL_HISTORY messages
			        if (/(FULL_HISTORY|HISTORY_RANGE)/.test(parsed[0])) { return; }

			        var txid = parsed[0];

			        // txid must be a string, or this message is not meant for us
			        if (typeof(txid) !== 'string') { return; }

			        if (matchesAnon(ctx, txid)) {
			            return void handleAnon(ctx.anon, txid, parsed.slice(1));
			        }

			        // iterate over authenticated rpc contexts and check if they are expecting
			        // a message with this txid
			        if (ctx.authenticated.some(function (rpc_ctx) {
			            var pending = rpc_ctx.pending[txid];
			            // not meant for you
			            if (typeof(pending) !== 'function') { return false; }

			            // if you're here, the message is for you...

			            if (parsed[1] !== 'ERROR') {
			                // if the server sent you a new cookie, replace the old one
			                if (/\|/.test(parsed[1]) && rpc_ctx.cookie !== parsed[1]) {
			                    rpc_ctx.cookie = parsed[1];
			                }
			                pending(void 0, parsed.slice(2));

			                // if successful, delete the callback...
			                delete rpc_ctx.pending[txid];
			                // prevent further iteration
			                return true;
			            }

			            // NO_COOKIE errors mean you failed to authenticate.
			            // request a new cookie and resend the query
			            if (parsed[2] === 'NO_COOKIE') {
			                rpc_ctx.send('COOKIE', "", function (e) {
			                    if (e) {
			                        console.error(e);
			                        return void pending(e);
			                    }

			                    // resend the same command again
			                    // give up if you've already tried resending
			                    if (rpc_ctx.resend(txid)) { delete rpc_ctx.pending[txid]; }
			                });
			                // prevent further iteration
			                return true;
			            }

			            // if you're here then your RPC passed authentication but had some other error
			            // call back with the error message
			            pending(parsed[2]);
			            // and delete the pending callback
			            delete rpc_ctx.pending[txid];

			            // prevent further iteration
			            return true;
			        })) {
			            // the message was handled, so stop here
			            return;
			        }

			        console.error("UNHANDLED RPC MESSAGE", msg);
			    };

			    var networks = [];
			    var contexts = [];

			    var initNetworkContext = function (network) {
			        var ctx = {
			            network: network,
			            connected: true,
			            anon: undefined,
			            authenticated: [],
			        };
			        networks.push(network);
			        contexts.push(ctx);

			        // add listeners...
			        network.on('message', function (msg, sender) {
			            if (sender !== network.historyKeeper) { return; }
			            onMsg(ctx, msg);
			        });

			        network.on('disconnect', function () {
			            ctx.connected = false;
			            if (ctx.anon) { ctx.anon.connected = false; }
			            ctx.authenticated.forEach(function (ctx) {
			                ctx.connected = false;
			            });
			        });

			        network.on('reconnect', function () {
			            if (ctx.anon) { ctx.anon.connected = true; }
			            ctx.authenticated.forEach(function (ctx) {
			                ctx.connected = true;
			            });
			        });
			        return ctx;
			    };

			    var getNetworkContext = function (network) {
			        var i;
			        networks.some(function (current, j) {
			            if (network !== current) { return false; }
			            i = j;
			            return true;
			        });

			        if (contexts[i]) { return contexts[i]; }
			        return initNetworkContext(network);
			    };

			    var initAuthenticatedRpc = function (networkContext, keys) {
			        var ctx = {
			            network: networkContext.network,
			            publicKey: keys.publicKeyString,
			            timeouts: {},
			            pending: {},
			            cookie: null,
			            connected: true,
			        };

			        var send = ctx.send = function (type, msg, _cb) {
			            var cb = Util.mkAsync(_cb);

			            if (!ctx.connected && type !== 'COOKIE') {
			                return void cb("DISCONNECTED");
			            }

			            // construct a signed message...

			            var data = [type, msg];
			            if (ctx.cookie && ctx.cookie.join) {
			                data.unshift(ctx.cookie.join('|'));
			            } else {
			                data.unshift(ctx.cookie);
			            }

			            var sig = signMsg(data, keys.signKey);

			            data.unshift(keys.publicKeyString);
			            data.unshift(sig);

			            // [sig, edPublicKey, cookie, type, msg]
			            return sendMsg(ctx, data, cb);
			        };

			        ctx.resend = function (txid) {
			            var pending = ctx.pending[txid];
			            if (pending.called) {
			                console.error("[%s] called too many times", txid);
			                return true;
			            }
			            pending.called++;

			            // update the cookie and signature...
			            pending.data[2] = ctx.cookie;
			            pending.data[0] = signMsg(pending.data.slice(2), keys.signKey);

			            // store the callback with a new txid
			            var new_txid = uid();
			            ctx.pending[new_txid] = pending;
			            // and delete the old one
			            delete ctx.pending[txid];

			            try {
			                return ctx.network.sendto(ctx.network.historyKeeper,
			                    JSON.stringify([new_txid, pending.data]));
			            } catch (e) {
			                console.log("failed to resend");
			                console.error(e);
			            }
			        };

			        send.unauthenticated = function (type, msg, _cb) {
			            var cb = Util.mkAsync(_cb);
			            if (!ctx.connected) { return void cb('DISCONNECTED'); }

			            // construct an unsigned message
			            var data = [null, keys.publicKeyString, null, type, msg];
			            if (ctx.cookie && ctx.cookie.join) {
			                data[2] = ctx.cookie.join('|');
			            } else {
			                data[2] = ctx.cookie;
			            }

			            return sendMsg(ctx, data, cb);
			        };

			        ctx.destroy = function () {
			            // clear all pending timeouts
			            Object.keys(ctx.timeouts).forEach(function (to) {
			                clearTimeout(to);
			            });

			            ctx.send('DESTROY', "", function () {});

			            // remove the ctx from the network's stack
			            var idx = networkContext.authenticated.indexOf(ctx);
			            if (idx === -1) { return; }
			            networkContext.authenticated.splice(idx, 1);
			        };

			        networkContext.authenticated.push(ctx);
			        return ctx;
			    };

			    var getAuthenticatedContext = function (networkContext, keys) {
			        if (!networkContext) { throw new Error('expected network context'); }

			        var publicKey = keys.publicKeyString;

			        var i;
			        networkContext.authenticated.some(function (ctx, j) {
			            if (ctx.publicKey !== publicKey) { return false; }
			            i = j;
			            return true;
			        });

			        if (networkContext.authenticated[i]) { return networkContext.authenticated[i]; }

			        return initAuthenticatedRpc(networkContext, keys);
			    };

			    var create = function (network, edPrivateKey, edPublicKey, _cb) {
			        if (typeof(_cb) !== 'function') { throw new Error("expected callback"); }

			        var cb = Util.mkAsync(_cb);

			        var signKey;

			        try {
			            signKey = Util.decodeBase64(edPrivateKey);
			            if (signKey.length !== 64) {
			                throw new Error('private key did not match expected length of 64');
			            }
			        } catch (err) {
			            return void cb(err);
			        }

			        try {
			            if (Util.decodeBase64(edPublicKey).length !== 32) {
			                return void cb('expected public key to be 32 uint');
			            }
			        } catch (err) { return void cb(err); }

			        if (!network) { return void cb('NO_NETWORK'); }

			        // get or create a context for the provided network
			        var net_ctx = getNetworkContext(network);

			        var rpc_ctx = getAuthenticatedContext(net_ctx, {
			            publicKeyString: edPublicKey,
			            signKey: signKey,
			        });

			        rpc_ctx.send('COOKIE', "", function (e) {
			            if (e) { return void cb(e); }
			            // callback to provide 'send' method to whatever needs it
			            cb(void 0, {
			                send: rpc_ctx.send,
			                destroy: rpc_ctx.destroy,
			            });
			        });
			    };

			    var initAnonRpc = function (networkContext) {
			        var ctx = {
			            network: networkContext.network,
			            timeouts: {},
			            pending: {},
			            connected: true,
			        };

			        // any particular network will only ever need one anonymous rpc
			        networkContext.anon = ctx;

			        ctx.send = function (type, msg, _cb) {
			            var cb = Util.mkAsync(_cb);
			            if (!ctx.connected) { return void cb('DISCONNECTED'); }

			            // construct an unsigned message...
			            var data = [type, msg];

			            // [type, msg]
			            return sendMsg(ctx, data, cb);
			        };

			        ctx.resend = function (txid) {
			            var pending = ctx.pending[txid];
			            if (pending.called) {
			                console.error("[%s] called too many times", txid);
			                return true;
			            }
			            pending.called++;

			            try {
			                return ctx.network.sendto(ctx.network.historyKeeper,
			                    JSON.stringify([txid, pending.data]));
			            } catch (e) {
			                console.log("failed to resend");
			                console.error(e);
			            }
			        };

			        ctx.destroy = function () {
			            // clear all pending timeouts
			            Object.keys(ctx.timeouts).forEach(function (to) {
			                clearTimeout(to);
			            });

			            networkContext.anon = undefined;
			        };

			        return ctx;
			    };

			    var getAnonContext = function (networkContext) {
			        return networkContext.anon || initAnonRpc(networkContext);
			    };

			    var createAnonymous = function (network, _cb) {
			        // enforce asynchrony
			        var cb = Util.mkAsync(_cb);

			        if (typeof(cb) !== 'function') { throw new Error("expected callback"); }
			        if (!network) { return void cb('NO_NETWORK'); }

			        // get or create a context for the provided network
			        var ctx = getAnonContext(getNetworkContext(network));

			        cb(void 0, {
			            send: ctx.send,
			            destroy: ctx.destroy,
			        });
			    };

			    return { create: create, createAnonymous: createAnonymous };
			};

			    if (module.exports) {
			        module.exports = factory(requireCommonUtil(), requireNaclFast());
			    }
			}());
		} (rpc));
		return rpc.exports;
	}

	var hasRequiredPinpad;

	function requirePinpad () {
		if (hasRequiredPinpad) return pinpad.exports;
		hasRequiredPinpad = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(function () {
			var factory = function (Util, Rpc) {
			    var create = function (network, proxy, _cb, Cache) {
			        if (typeof(_cb) !== 'function') { throw new Error("Expected callback"); }
			        var cb = Util.once(Util.mkAsync(_cb));

			        if (!network) { return void cb('INVALID_NETWORK'); }
			        if (!proxy) { return void cb('INVALID_PROXY'); }

			        var edPrivate = proxy.edPrivate;
			        var edPublic = proxy.edPublic;

			        if (!(edPrivate && edPublic)) { return void cb('INVALID_KEYS'); }

			        Rpc.create(network, edPrivate, edPublic, function (e, rpc) {
			            if (e) { return void cb(e); }

			            var exp = {};

			            exp.destroy = rpc.destroy;

			            // expose the supplied publicKey as an identifier
			            exp.publicKey = edPublic;

			            // expose the RPC module's raw 'send' command
			            exp.send = rpc.send;

			            // you can ask the server to pin a particular channel for you
			            exp.pin = function (channels, _cb) {
			                var cb = Util.once(Util.mkAsync(_cb));
			                if (!Array.isArray(channels)) {
			                    return void cb('[TypeError] pin expects an array');
			                }
			                rpc.send('PIN', channels, cb);
			            };

			            // you can also ask to unpin a particular channel
			            exp.unpin = function (channels, _cb) {
			                var cb = Util.once(Util.mkAsync(_cb));
			                if (!Array.isArray(channels)) {
			                    return void cb('[TypeError] pin expects an array');
			                }
			                rpc.send('UNPIN', channels, cb);
			            };

			            // Get data for the admin panel
			            exp.adminRpc = function (obj, cb) {
			                if (!obj.cmd) {
			                    setTimeout(function () {
			                        cb('[TypeError] admin rpc expects a command');
			                    });
			                    return;
			                }
			                var params = [obj.cmd, obj.data];
			                rpc.send('ADMIN', params, cb);
			            };

			            // ask the server what it thinks your hash is
			            exp.getServerHash = function (cb) {
			                rpc.send('GET_HASH', edPublic, function (e, hash) {
			                    if (!(hash && hash[0])) {
			                        return void cb('NO_HASH_RETURNED');
			                    }
			                    cb(e, Array.isArray(hash) && hash[0] || undefined);
			                });
			            };

			            // if local and remote hashes don't match, send a reset
			            exp.reset = function (channels, _cb) {
			                var cb = Util.once(Util.mkAsync(_cb));
			                if (!Array.isArray(channels)) {
			                    return void cb('[TypeError] pin expects an array');
			                }
			                rpc.send('RESET', channels, cb);
			            };

			            // get the combined size of all channels (in bytes) for all the
			            // channels which the server has pinned for your publicKey
			            exp.getFileListSize = function (cb) {
			                rpc.send('GET_TOTAL_SIZE', undefined, function (e, response) {
			                    if (e) { return void cb(e); }
			                    if (response && response.length && typeof(response[0]) === 'number') {
			                        cb(void 0, response[0]);
			                    } else {
			                        cb('INVALID_RESPONSE');
			                    }
			                });
			            };

			            // Get the storage limit associated with your publicKey
			            exp.getLimit = function (cb) {
			                rpc.send('GET_LIMIT', undefined, function (e, response) {
			                    if (e) { return void cb(e); }
			                    if (response && response.length && typeof(response[0]) === "number") {
			                        cb (void 0, response[0], response[1], response[2]);
			                    } else {
			                        cb('INVALID_RESPONSE');
			                    }
			                });
			            };

			            exp.trimHistory = function (data, _cb) {
			                var cb = Util.once(Util.mkAsync(_cb));
			                if (typeof(data) !== 'object' || !data.channel || !data.hash) {
			                    return void cb('INVALID_ARGUMENTS');
			                }
			                rpc.send('TRIM_HISTORY', data, function (e) {
			                    if (e) { return cb(e); }
			                    cb();
			                });
			            };

			            exp.clearOwnedChannel = function (channel, cb) {
			                if (typeof(channel) !== 'string' || channel.length !== 32) {
			                    return void cb('INVALID_ARGUMENTS');
			                }
			                rpc.send('CLEAR_OWNED_CHANNEL', channel, function (e) {
			                    if (e) { return cb(e); }
			                    cb();
			                });
			            };

			            exp.removeOwnedChannel = function (channel, cb, reason) {
			                if (typeof(channel) !== 'string' || [32,48].indexOf(channel.length) === -1) {
			                    console.error('invalid channel to remove', channel);
			                    return void cb('INVALID_ARGUMENTS');
			                }
			                rpc.send('REMOVE_OWNED_CHANNEL', {
			                    channel: channel,
			                    reason: reason
			                }, function (e, response) {
			                    if (e) { return void cb(e); }
			                    if (response && response.length && response[0] === "OK") {
			                        cb();
			                        if (Cache && Cache.clearChannel) {
			                            Cache.clearChannel(channel);
			                        }
			                    } else {
			                        cb('INVALID_RESPONSE');
			                    }
			                });
			            };

			            exp.removePins = function (cb) {
			                rpc.send('REMOVE_PINS', undefined, function (e, response) {
			                    if (e) { return void cb(e); }
			                    if (response && response.length && response[0] === "OK") {
			                        cb();
			                    } else {
			                        cb('INVALID_RESPONSE');
			                    }
			                });
			            };

			            exp.uploadComplete = function (id, cb) {
			                rpc.send('UPLOAD_COMPLETE', id, function (e, res) {
			                    if (e) { return void cb(e); }
			                    var id = res[0];
			                    if (typeof(id) !== 'string') {
			                        return void cb('INVALID_ID');
			                    }
			                    cb(void 0, id);
			                });
			            };

			            exp.ownedUploadComplete = function (id, cb) {
			                rpc.send('OWNED_UPLOAD_COMPLETE', id, function (e, res) {
			                    if (e) { return void cb(e); }
			                    var id = res[0];
			                    if (typeof(id) !== 'string') {
			                        return void cb('INVALID_ID');
			                    }
			                    cb(void 0, id);
			                });
			            };

			            exp.uploadStatus = function (data, cb) {
			                if (typeof(data?.size) !== 'number') {
			                    return void setTimeout(function () {
			                        cb('INVALID_SIZE');
			                    });
			                }
			                rpc.send('UPLOAD_STATUS', data, function (e, res) {
			                    if (e) { return void cb(e); }
			                    var pending = res[0];
			                    if (typeof(pending) !== 'boolean') {
			                        return void cb('INVALID_RESPONSE');
			                    }
			                    cb(void 0, pending);
			                });
			            };

			            exp.uploadCancel = function (data, cb) {
			                rpc.send('UPLOAD_CANCEL', data, function (e) {
			                    if (e) { return void cb(e); }
			                    cb();
			                });
			            };

			            // Get data for the admin panel
			            exp.setMetadata = function (obj, cb) {
			                rpc.send('SET_METADATA', {
			                    channel: obj.channel,
			                    command: obj.command,
			                    value: obj.value
			                }, cb);
			            };

			            cb(e, exp);
			        });
			    };

			    return { create: create };
			};
			    if (module.exports) {
			        module.exports = factory(requireCommonUtil(), requireRpc());
			    }
			}());
		} (pinpad));
		return pinpad.exports;
	}

	var pinpadExports = requirePinpad();
	var Pinpad = /*@__PURE__*/getDefaultExportFromCjs(pinpadExports);

	var commonRealtime = {exports: {}};

	var hasRequiredCommonRealtime;

	function requireCommonRealtime () {
		if (hasRequiredCommonRealtime) return commonRealtime.exports;
		hasRequiredCommonRealtime = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = () => {
			    var common = {};

			    /*
			        TODO make this not blow up when disconnected or lagging...
			    */
			    common.whenRealtimeSyncs = function (realtime, cb) {
			        if (typeof(realtime.getAuthDoc) !== 'function') {
			            return void console.error('improper use of this function');
			        }
			        setTimeout(function () {
			            if (realtime.getAuthDoc() === realtime.getUserDoc()) {
			                return void cb();
			            } else {
			                realtime.onSettle(cb);
			            }
			        }, 0);
			    };

			    return common;
			};

			if (module.exports) {
			    module.exports = factory();
			}

			})();
		} (commonRealtime));
		return commonRealtime.exports;
	}

	var commonRealtimeExports = requireCommonRealtime();
	var Realtime = /*@__PURE__*/getDefaultExportFromCjs(commonRealtimeExports);

	var userObject = {exports: {}};

	var userObjectSetter = {exports: {}};

	var hasRequiredUserObjectSetter;

	function requireUserObjectSetter () {
		if (hasRequiredUserObjectSetter) return userObjectSetter.exports;
		hasRequiredUserObjectSetter = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = (Util, Hash, Realtime) => {
			    let window = globalThis;
			    var module = {};

			    module.setCustomize = (/*data*/) => {
			    };

			    var clone = function (o) {
			        try { return JSON.parse(JSON.stringify(o)); }
			        catch (e) { return undefined; }
			    };

			    module.init = function (config, exp, files) {
			        var loggedIn = config.loggedIn;
			        var sharedFolder = config.sharedFolder;

			        var readOnly = config.readOnly;

			        var Messages = config.Messages || {};
			        var ROOT = exp.ROOT;
			        var FILES_DATA = exp.FILES_DATA;
			        var STATIC_DATA = exp.STATIC_DATA;
			        var OLD_FILES_DATA = exp.OLD_FILES_DATA;
			        var UNSORTED = exp.UNSORTED;
			        var TRASH = exp.TRASH;
			        var TEMPLATE = exp.TEMPLATE;
			        var SHARED_FOLDERS = exp.SHARED_FOLDERS;
			        var SHARED_FOLDERS_TEMP = exp.SHARED_FOLDERS_TEMP;

			        var debug = exp.debug;

			        let missingRtChannel = {};

			        exp._setReadOnly = function (state) {
			            readOnly = state;
			            if (!readOnly) { exp.fixFiles(); }
			        };

			        exp.setHref = function (channel, id, href) {
			            if (!id && !channel) { return; }
			            if (readOnly) { return; }
			            var ids = id ? [id] : exp.findChannels([channel]);
			            ids.forEach(function (i) {
			                var data = exp.getFileData(i, true);
			                var oldHref = exp.getHref(data);
			                if (oldHref === href) { return; }
			                data.href = exp.cryptor.encrypt(href);
			                // Recompute roHref for form (auditor link)
			                const parsed = Hash.parsePadUrl(href);
			                if (parsed.type !== "form") { return; }
			                const secret = Hash.getSecrets(parsed.type,
			                                parsed.hash, data.password);
			                data.roHref = '/' + parsed.type + '/#' + Hash.getViewHashFromKeys(secret);
			            });
			        };

			        exp.setPadAttribute = function (href, attr, value, cb) {
			            cb = cb || function () {};
			            if (readOnly) { return void cb('EFORBIDDEN'); }
			            var id = exp.getIdFromHref(href);
			            if (!id) { return void cb("E_INVAL_HREF"); }
			            if (!attr || !attr.trim()) { return void cb("E_INVAL_ATTR"); }
			            var data = exp.getFileData(id, true);
			            if (attr === "href") {
			                exp.setHref(null, id, value);
			            } else if (!value) {
			                delete data[attr];
			            } else {
			                data[attr] = clone(value);
			            }
			            cb(null);
			        };
			        exp.getPadAttribute = function (href, attr, cb) {
			            cb = cb || function () {};
			            var id = exp.getIdFromHref(href);
			            if (!id) { return void cb(null, undefined); }
			            var data = exp.getFileData(id);
			            cb(null, clone(data[attr]));
			        };

			        exp.pushData = function (_data, cb) {
			            if (typeof cb !== "function") { cb = function () {}; }
			            if (readOnly) { return void cb('EFORBIDDEN'); }
			            var id = Util.createRandomInteger();
			            var data = clone(_data);
			            // If we were given an edit link, encrypt its value if needed
			            if (data.href && data.href.indexOf('#') !== -1) { data.href = exp.cryptor.encrypt(data.href); }

			            files[FILES_DATA][id] = data;
			            cb(null, id);
			        };
			        exp.pushLink = function (_data, cb) {
			            if (typeof cb !== "function") { cb = function () {}; }
			            if (readOnly) { return void cb('EFORBIDDEN'); }
			            var id = Util.createRandomInteger();
			            var data = clone(_data);
			            files[STATIC_DATA][id] = data;
			            cb(null, id);
			        };

			        exp.pushSharedFolder = function (_data, cb) {
			            if (typeof cb !== "function") { cb = function () {}; }
			            if (readOnly) { return void cb('EFORBIDDEN'); }
			            var data = clone(_data);

			            // Check if we already have this shared folder in our drive
			            var exists;
			            if (Object.keys(files[SHARED_FOLDERS]).some(function (k) {
			                if (files[SHARED_FOLDERS][k].channel === data.channel) {
			                    // We already know this shared folder. Check if we can get better access rights
			                    if (data.href && !files[SHARED_FOLDERS][k].href) {
			                        files[SHARED_FOLDERS][k].href = data.href;
			                    }
			                    exists = k;
			                    return true;
			                }
			            })) {
			                return void cb ('EEXISTS', exists);
			            }

			            // Add the folder
			            if (!loggedIn || config.testMode) {
			                return void cb("EAUTH");
			            }
			            var id = Util.createRandomInteger();
			            if (data.href && data.href.indexOf('#') !== -1) { data.href = exp.cryptor.encrypt(data.href); }
			            files[SHARED_FOLDERS][id] = data;
			            cb(null, id);
			        };

			        exp.deprecateSharedFolder = function (id, reason) {
			            if (readOnly) { return; }
			            var data = files[SHARED_FOLDERS][id];
			            if (!data) { return; }
			            var ro = !data.href || exp.cryptor.decrypt(data.href).indexOf('#') === -1;
			            if (!ro) {
			                var obj = files[SHARED_FOLDERS_TEMP][id] = JSON.parse(JSON.stringify(data));
			                obj.legacy = reason !== "PASSWORD_CHANGE";
			            }
			            var paths = exp.findFile(Number(id));
			            exp.delete(paths, null, true);
			            delete files[SHARED_FOLDERS][id];
			        };

			        // FILES DATA
			        var spliceFileData = function (id) {
			            if (readOnly) { return; }
			            delete files[FILES_DATA][id];
			        };

			        // Find files in FILES_DATA that are not anymore in the drive, and remove them from
			        // FILES_DATA.
			        exp.checkDeletedFiles = function (cb) {
			            if (!loggedIn && !config.testMode) { return void cb(); }
			            if (readOnly) { return void cb('EFORBIDDEN'); }

			            var filesList = exp.getFiles([ROOT, 'hrefArray', TRASH]);
			            var toClean = [];
			            exp.getFiles([FILES_DATA, SHARED_FOLDERS, STATIC_DATA]).forEach(function (id) {
			                if (filesList.indexOf(id) === -1) {
			                    var fd = exp.isSharedFolder(id) ? files[SHARED_FOLDERS][id] : exp.getFileData(id);
			                    var channelId = fd.channel;
			                    if (fd.lastVersion) { toClean.push(Hash.hrefToHexChannelId(fd.lastVersion)); }
			                    if (fd.rtChannel) { toClean.push(fd.rtChannel); }
			                    if (channelId) { toClean.push(channelId); }
			                    if (exp.isSharedFolder(id)) {
			                        delete files[SHARED_FOLDERS][id];
			                        if (config.removeProxy) { config.removeProxy(id); }
			                    } else if (files[STATIC_DATA][id]) {
			                        delete files[STATIC_DATA][id];
			                    } else {
			                        spliceFileData(id);
			                    }
			                }
			            });
			            if (!toClean.length) { return void cb(); }
			            cb(null, toClean);
			        };
			        var deleteHrefs = function (ids) {
			            if (readOnly) { return; }
			            ids.forEach(function (obj) {
			                var idx = files[obj.root].indexOf(obj.id);
			                files[obj.root].splice(idx, 1);
			            });
			        };
			        var deleteMultipleTrashRoot = function (roots) {
			            if (readOnly) { return; }
			            roots.forEach(function (obj) {
			                var idx = files[TRASH][obj.name].indexOf(obj.el);
			                files[TRASH][obj.name].splice(idx, 1);
			            });
			        };
			        exp.deleteMultiplePermanently = function (paths, nocheck, cb) {
			            if (readOnly) { return void cb('EFORBIDDEN'); }

			            var allFilesPaths = paths.filter(function(x) { return exp.isPathIn(x, [FILES_DATA]); });

			            if (!loggedIn && !config.testMode) {
			                allFilesPaths.forEach(function (path) {
			                    var id = path[1];
			                    if (!id) { return; }
			                    spliceFileData(id);
			                });
			                return void cb();
			            }

			            var hrefPaths = paths.filter(function(x) { return exp.isPathIn(x, ['hrefArray']); });
			            var rootPaths = paths.filter(function(x) { return exp.isPathIn(x, [ROOT]); });
			            var trashPaths = paths.filter(function(x) { return exp.isPathIn(x, [TRASH]); });

			            var ids = [];
			            hrefPaths.forEach(function (path) {
			                var id = exp.find(path);
			                ids.push({
			                    root: path[0],
			                    id: id
			                });
			            });
			            deleteHrefs(ids);

			            rootPaths.forEach(function (path) {
			                var parentPath = path.slice();
			                var key = parentPath.pop();
			                var parentEl = exp.find(parentPath);
			                delete parentEl[key];
			            });

			            var trashRoot = [];
			            trashPaths.forEach(function (path) {
			                var parentPath = path.slice();
			                var key = parentPath.pop();
			                var parentEl = exp.find(parentPath);
			                // Trash root: we have array here, we can't just splice with the path otherwise we might break the path
			                // of another element in the loop
			                if (path.length === 4) {
			                    trashRoot.push({
			                        name: path[1],
			                        el: parentEl
			                    });
			                    return;
			                }
			                // Trash but not root: it's just a tree so remove the key
			                delete parentEl[key];
			            });
			            deleteMultipleTrashRoot(trashRoot);

			            // In some cases, we want to remove pads from a location without removing them from
			            // FILES_DATA (replaceHref)
			            if (!nocheck) { exp.checkDeletedFiles(cb); }
			            else { cb(); }
			        };

			        // Move

			        // From another drive
			        exp.copyFromOtherDrive = function (path, element, data, key) {
			            if (readOnly) { return; }
			            // Copy files data
			            // We have to remove pads that are already in the current proxy to make sure
			            // we won't create duplicates

			            var toRemove = [];
			            Object.keys(data).forEach(function (id) {
			                id = Number(id);
			                // Find and maybe update existing pads with the same channel id
			                var d = data[id];
			                // If we were given a static link, copy to STATIC_DATA
			                if (d.static) {
			                    delete d.static;
			                    files[STATIC_DATA][id] = d;
			                    return;
			                }
			                // If we were given an edit link, encrypt its value if needed
			                if (d.href) { d.href = exp.cryptor.encrypt(d.href); }
			                var found = false;
			                for (var i in files[FILES_DATA]) {
			                    if (files[FILES_DATA][i].channel === d.channel) {
			                        // Update href?
			                        if (!files[FILES_DATA][i].href) {
			                            files[FILES_DATA][i].href = d.href;
			                        }
			                        found = true;
			                        break;
			                    }
			                }
			                if (found) {
			                    toRemove.push(id);
			                    return;
			                }
			                files[FILES_DATA][id] = d;
			            });

			            // Remove existing pads from the "element" variable
			            if (exp.isFile(element) && toRemove.indexOf(element) !== -1) {
			                exp.log(Messages.sharedFolders_duplicate);
			                return;
			            } else if (exp.isFolder(element)) {
			                var _removeExisting = function (root) {
			                    for (var k in root) {
			                        if (exp.isFile(root[k])) {
			                            if (toRemove.indexOf(root[k]) !== -1) {
			                                exp.log(Messages.sharedFolders_duplicate);
			                                delete root[k];
			                            }
			                        } else if (exp.isFolder(root[k])) {
			                            _removeExisting(root[k]);
			                        }
			                    }
			                };
			                _removeExisting(element);
			            }


			            // Copy file or folder
			            var newParent = exp.find(path);
			            var tempName = exp.isFile(element) ? Hash.createChannelId() : key;
			            if (exp.isFolder(element) && tempName !== Messages.fm_newFolder &&
			                typeof(newParent[tempName]) !== "undefined") {
			                throw {
			                    error: 'E_DUPLICATE_FOLDER_NAME',
			                    folderName: tempName,
			                    message: Messages.fo_unavailableName
			                };
			            }
			            var newName = exp.getAvailableName(newParent, tempName);
			            if (Array.isArray(newParent)) {
			                newParent.push(element);
			                return;
			            }
			            newParent[newName] = element;
			        };

			        // From the same drive
			        var pushToTrash = function (name, element, path) {
			            if (readOnly) { return; }

			            var trash = files[TRASH];
			            if (typeof(trash[name]) === "undefined") { trash[name] = []; }
			            var trashArray = trash[name];
			            var trashElement = {
			                element: element,
			                path: path
			            };
			            trashArray.push(trashElement);
			        };
			        exp.copyElement = function (elementPath, newParentPath) {
			            if (readOnly) { return; }
			            if (exp.comparePath(elementPath, newParentPath)) { return; } // Nothing to do...
			            var element = exp.find(elementPath);
			            var newParent = exp.find(newParentPath);

			            // Move to Trash
			            if (exp.isPathIn(newParentPath, [TRASH])) {
			                if (!elementPath || elementPath.length < 2 || elementPath[0] === TRASH) {
			                    debug("Can't move an element from the trash to the trash: ", elementPath);
			                    return;
			                }
			                var key = elementPath[elementPath.length - 1];
			                var elName = exp.isPathIn(elementPath, ['hrefArray']) ? exp.getTitle(element) : key;
			                var parentPath = elementPath.slice();
			                parentPath.pop();
			                pushToTrash(elName, element, parentPath);
			                return true;
			            }
			            // Move to hrefArray
			            if (exp.isPathIn(newParentPath, ['hrefArray'])) {
			                if (exp.isFolder(element)) {
			                    exp.log(Messages.fo_moveUnsortedError);
			                    return;
			                } else {
			                    if (elementPath[0] === newParentPath[0]) { return; }
			                    var fileRoot = newParentPath[0];
			                    if (files[fileRoot].indexOf(element) === -1) {
			                        files[fileRoot].push(element);
			                    }
			                    return true;
			                }
			            }
			            // Move to root
			            var newName = exp.isFile(element) ?
			                            exp.getAvailableName(newParent, Hash.createChannelId()) :
			                            exp.isInTrashRoot(elementPath) ?
			                              elementPath[1] : elementPath.pop();

			            if (typeof(newParent[newName]) !== "undefined") {
			                return {
			                    error: 'E_DUPLICATE_FOLDER_NAME',
			                    folderName: newName,
			                    message: Messages.fo_unavailableName
			                };
			            }
			            newParent[newName] = element;
			            return true;
			        };

			        // FORGET (move with href not path)
			        exp.forget = function (href) {
			            if (readOnly) { return; }

			            var id = exp.getIdFromHref(href);
			            if (!id) { return; }
			            if (!loggedIn && !config.testMode) {
			                // delete permanently
			                spliceFileData(id);
			                return true;
			            }
			            var paths = exp.findFile(id);
			            exp.move(paths, [TRASH]);
			            return true;
			        };

			        // REPLACE
			        // If all the occurences of an href are in the trash, remove them and add the file in root.
			        // This is use with setPadTitle when we open a stronger version of a deleted pad
			        exp.restoreHref = function (href) {
			            if (readOnly) { return; }

			            var idO = exp.getIdFromHref(href);

			            if (!idO || !exp.isFile(idO)) { return; }

			            var paths = exp.findFile(idO);

			            // Remove all the occurences in the trash
			            // If all the occurences are in the trash or no occurence, add the pad to root
			            var allInTrash = true;
			            paths.forEach(function (p) {
			                if (p[0] === TRASH) {
			                    exp.delete(p, null, true); // 3rd parameter means skip "checkDeletedFiles"
			                    return;
			                }
			                allInTrash = false;
			            });
			            if (allInTrash) {
			                exp.add(idO);
			            }
			        };

			        exp.add = function (id, path) {
			            if (readOnly) { return; }

			            if (!loggedIn && !config.testMode) { return; }
			            id = Number(id);
			            var data = files[FILES_DATA][id] || files[STATIC_DATA][id] || files[SHARED_FOLDERS][id];
			            if (!data || typeof(data) !== "object") { return; }
			            var newPath = path, parentEl;
			            if (path && !Array.isArray(path)) {
			                newPath = decodeURIComponent(path).split(',');
			            }
			            // Add to href array
			            if (path && exp.isPathIn(newPath, ['hrefArray'])) {
			                parentEl = exp.find(newPath);
			                parentEl.push(id);
			                return;
			            }
			            // Add to root if no path
			            var filesList = exp.getFiles([ROOT, TRASH, 'hrefArray']);
			            if (filesList.indexOf(id) === -1 && !newPath) {
			                newPath = [ROOT];
			            }
			            // Add to root
			            if (path && exp.isPathIn(newPath, [ROOT])) {
			                parentEl = exp.find(newPath);
			                if (parentEl) {
			                    var newName = exp.getAvailableName(parentEl, Hash.createChannelId());
			                    parentEl[newName] = id;
			                    return;
			                } else {
			                    parentEl = exp.find([ROOT]);
			                    newPath.slice(1).forEach(function (folderName) {
			                        parentEl = parentEl[folderName] = parentEl[folderName] || {};
			                    });
			                    parentEl[Hash.createChannelId()] = id;
			                }
			            }
			        };

			        exp.setFolderData = function (path, key, value, cb) {
			            if (readOnly) { return; }

			            var folder = exp.find(path);
			            if (!exp.isFolder(folder) || exp.isSharedFolder(folder)) { return; }
			            if (!exp.hasFolderData(folder)) {
			                var hashKey = "000" + Hash.createChannelId().slice(0, -3);
			                folder[hashKey] = {
			                    metadata: true
			                };
			            }
			            exp.getFolderData(folder)[key] = value;
			            cb();
			        };

			        /**
			         * INTEGRITY CHECK
			         */

			        var onSync = function (next) {
			            if (exp.rt) {
			                exp.rt.sync();
			                Realtime.whenRealtimeSyncs(exp.rt, next);
			            } else {
			                window.setTimeout(next, 1000);
			            }
			        };

			        exp.migrateReadOnly = function (cb) {
			            if (readOnly || !config.editKey) { return void cb({error: 'EFORBIDDEN'}); }
			            if (files.version >= 2) { return void cb(); } // Already migrated, nothing to do
			            files.migrateRo = 1;
			            var next = function () {
			                var copy = JSON.parse(JSON.stringify(files));
			                exp.reencrypt(config.editKey, config.editKey, copy);
			                setTimeout(function () {
			                    if (files.version >= 2) {
			                        // Already migrated by another user while we were re-encrypting
			                        return void cb();
			                    }
			                    Object.keys(copy).forEach(function (k) {
			                        files[k] = copy[k];
			                    });
			                    files.version = 2;
			                    delete files.migrateRo;

			                    onSync(cb);
			                }, 1000);
			            };
			            onSync(next);
			        };

			        exp.migrate = function (cb) {
			            if (readOnly) { return void cb(); }
			            // Make sure unsorted doesn't exist anymore
			            // Note: Unsorted only works with the old structure where pads are href
			            // It should be called before the migration code
			            var fixUnsorted = function () {
			                if (!files[UNSORTED] || !files[OLD_FILES_DATA]) { return; }
			                debug("UNSORTED still exists in the object, removing it...");
			                var us = files[UNSORTED];
			                if (us.length === 0) {
			                    delete files[UNSORTED];
			                    return;
			                }
			                us.forEach(function (el) {
			                    if (typeof el !== "string") {
			                        return;
			                    }
			                    var data = files[OLD_FILES_DATA].filter(function (x) {
			                        return x.href === el;
			                    });
			                    if (data.length === 0) {
			                        files[OLD_FILES_DATA].push({
			                            href: el
			                        });
			                    }
			                    return;
			                });
			                delete files[UNSORTED];
			            };
			            // mergeDrive...
			            var migrateToNewFormat = function (todo) {
			                if (!files[OLD_FILES_DATA]) {
			                    return void todo();
			                }
			                try {
			                    debug("Migrating file system...");
			                    files.migrate = 1;
			                    var next = function () {
			                        var oldData = files[OLD_FILES_DATA].slice();
			                        if (!files[FILES_DATA]) {
			                            files[FILES_DATA] = {};
			                        }
			                        var newData = files[FILES_DATA];
			                        //var oldFiles = oldData.map(function (o) { return o.href; });
			                        oldData.forEach(function (obj) {
			                            if (!obj || !obj.href) { return; }
			                            var href = obj.href;
			                            var id = Util.createRandomInteger();
			                            var paths = exp.findFile(href);
			                            var data = obj;
			                            var key = Hash.createChannelId();
			                            if (data) {
			                                newData[id] = data;
			                            } else {
			                                newData[id] = {href: href};
			                            }
			                            paths.forEach(function (p) {
			                                var parentPath = p.slice();
			                                var okey = parentPath.pop(); // get the parent
			                                var parent = exp.find(parentPath);
			                                if (exp.isInTrashRoot(p)) {
			                                    parent.element = id;
			                                    newData[id].filename = p[1];
			                                    return;
			                                }
			                                if (exp.isPathIn(p, ['hrefArray'])) {
			                                    parent[okey] = id;
			                                    return;
			                                }
			                                // else root or trash (not trashroot)
			                                parent[key] = id;
			                                newData[id].filename = okey;
			                                delete parent[okey];
			                            });
			                        });
			                        delete files[OLD_FILES_DATA];
			                        delete files.migrate;
			                        todo();
			                    };
			                    onSync(next);
			                } catch(e) {
			                    console.error(e);
			                    todo();
			                }
			            };

			            fixUnsorted();
			            migrateToNewFormat(cb);
			        };

			        exp.fixFiles = function (silent) {
			            // Explore the tree and check that everything is correct:
			            //  * 'root', 'trash', 'unsorted' and 'filesData' exist and are objects
			            //  * ROOT: Folders are objects, files are href
			            //  * TRASH: Trash root contains only arrays, each element of the array is an object {element:.., path:..}
			            //  * OLD_FILES_DATA: - Data (title, cdate, adte) are stored in filesData. filesData contains only href keys linking to object with title, cdate, adate.
			            //                - Dates (adate, cdate) can be parsed/formatted
			            //                - All files in filesData should be either in 'root', 'trash' or 'unsorted'. If that's not the case, copy the fily to 'unsorted'
			            //  * TEMPLATE: Contains only files (href), and does not contains files that are in ROOT

			            // We can't fix anything in read-only mode: abort
			            if (readOnly) { return; }

			            if (silent) { debug = function () {}; }

			            var t0 = +new Date();
			            debug("Cleaning file system...");

			            var before = JSON.stringify(files);

			            var fixRoot = function (elem) {
			                if (typeof(files[ROOT]) !== "object") { debug("ROOT was not an object"); files[ROOT] = {}; }
			                var element = elem || files[ROOT];
			                if (!element) { return console.error("Invalid element in root"); }
			                var nbMetadataFolders = 0;
			                // caching this variables saves a lot of hashmap lookups in this loop
			                var static_data = files[STATIC_DATA];
			                var files_data = files[FILES_DATA];
			                var element_el;
			                for (var el in element) {
			                    element_el = element[el];
			                    if (element_el === null) {
			                        console.error('element[%s] is null', el);
			                        delete element[el];
			                        continue;
			                    }
			                    if (exp.isFolderData(element_el)) {
			                        if (nbMetadataFolders !== 0) {
			                            debug("Multiple metadata files in folder");
			                            delete element[el];
			                        }
			                        nbMetadataFolders++;
			                        continue;
			                    }
			                    if (!exp.isFile(element_el, true) && !exp.isFolder(element_el)) {
			                        debug("An element in ROOT was not a folder nor a file. ", element_el);
			                        delete element[el];
			                        continue;
			                    }
			                    if (exp.isFolder(element_el)) {
			                        fixRoot(element_el);
			                        continue;
			                    }
			                    if (typeof element_el === "string") {
			                        // We have an old file (href) which is not in filesData: add it
			                        var id = Util.createRandomInteger();
			                        var key = Hash.createChannelId();
			                        files_data[id] = {
			                            href: exp.cryptor.encrypt(element_el),
			                            filename: el
			                        };
			                        element[key] = id;
			                        delete element[el];
			                    }
			                    if (typeof element_el === "number") {
			                        var data = files_data[element_el] || static_data[element_el];
			                        if (!data) {
			                            debug("An element in ROOT doesn't have associated data", element_el, el);
			                            delete element[el];
			                        }
			                    }
			                }
			            };
			            var fixTrashRoot = function () {
			                if (sharedFolder) { return; }
			                if (typeof(files[TRASH]) !== "object") { debug("TRASH was not an object"); files[TRASH] = {}; }
			                var tr = files[TRASH];
			                var toClean;
			                var addToClean = function (obj, idx, el) {
			                    if (typeof(obj) !== "object") { toClean.push(idx); return; }

			                    // shared folders have their own userObject
			                    if (exp.isSharedFolder(obj.element)) { return; }

			                    if (!exp.isFile(obj.element, true) &&
			                        !exp.isFolder(obj.element)) { toClean.push(idx); return; }
			                    if (!Array.isArray(obj.path)) { toClean.push(idx); return; }
			                    if (typeof obj.element === "string") {
			                        // We have an old file (href) which is not in filesData: add it
			                        var id = Util.createRandomInteger();
			                        files[FILES_DATA][id] = {
			                            href: exp.cryptor.encrypt(obj.element),
			                            filename: el
			                        };
			                        obj.element = id;
			                    }
			                    if (exp.isFolder(obj.element)) { fixRoot(obj.element); }
			                    if (typeof obj.element === "number") {
			                        var data = files[FILES_DATA][obj.element] || files[STATIC_DATA][obj.element];
			                        if (!data) {
			                            debug("An element in TRASH doesn't have associated data", obj.element, el);
			                            toClean.push(idx);
			                        }
			                    }

			                };
			                for (var el in tr) {
			                    if (!Array.isArray(tr[el])) {
			                        debug("An element in TRASH root is not an array. ", tr[el]);
			                        delete tr[el];
			                    } else if (tr[el].length === 0) {
			                        debug("Empty array in TRASH root. ", tr[el]);
			                        delete tr[el];
			                    } else {
			                        toClean = [];
			                        for (var j=0; j<tr[el].length; j++) {
			                            addToClean(tr[el][j], j, el);
			                        }
			                        for (var i = toClean.length-1; i>=0; i--) {
			                            tr[el].splice(toClean[i], 1);
			                        }
			                    }
			                }
			            };
			            var fixTemplate = function () {
			                if (sharedFolder) { return; }
			                if (!Array.isArray(files[TEMPLATE])) { debug("TEMPLATE was not an array"); files[TEMPLATE] = []; }
			                var dedup = Util.deduplicateString(files[TEMPLATE]);
			                if (dedup.length !== files[TEMPLATE].length) {
			                    files[TEMPLATE] = dedup;
			                }
			                var us = files[TEMPLATE];
			                var rootFiles = exp.getFiles([ROOT]);
			                var toClean = [];
			                us.forEach(function (el, idx) {
			                    if (!exp.isFile(el, true) || rootFiles.indexOf(el) !== -1) {
			                        toClean.push(el);
			                        return;
			                    }
			                    if (typeof el === "string") {
			                        // We have an old file (href) which is not in filesData: add it
			                        var id = Util.createRandomInteger();
			                        files[FILES_DATA][id] = {
			                            href: exp.cryptor.encrypt(el)
			                        };
			                        us[idx] = id;
			                        return;
			                    }
			                    if (typeof el === "number") {
			                        var data = files[FILES_DATA][el];
			                        if (!data) {
			                            debug("An element in TEMPLATE doesn't have associated data", el);
			                            toClean.push(el);
			                        }
			                    }
			                });
			                toClean.forEach(function (el) {
			                    var idx = us.indexOf(el);
			                    if (idx !== -1) {
			                        us.splice(idx, 1);
			                    }
			                });
			            };
			            var fixFilesData = function () {
			                if (typeof files[FILES_DATA] !== "object") { debug("FILES_DATA was not an object"); files[FILES_DATA] = {}; }
			                var fd = files[FILES_DATA];
			                var rootFiles = exp.getFiles([ROOT, TRASH, 'hrefArray']);
			                var root = exp.find([ROOT]);
			                var toClean = [];
			                for (var id in fd) {
			                    if (String(id) !== String(Number(id))) {
			                        debug("Invalid file ID in filesData.", id);
			                        toClean.push(id);
			                        continue;
			                    }
			                    id = Number(id);
			                    var el = fd[id];

			                    // Clean corrupted data
			                    if (!el || typeof(el) !== "object") {
			                        debug("An element in filesData was not an object.", el);
			                        toClean.push(id);
			                        continue;
			                    }
			                    // Clean missing href
			                    if (!el.href && !el.roHref) {
			                        debug("Removing an element in filesData with a missing href.", el);
			                        toClean.push(id);
			                        continue;
			                    }

			                    var decryptedHref;
			                    try {
			                        decryptedHref = el.href && ((el.href.indexOf('#') !== -1) ? el.href : exp.cryptor.decrypt(el.href));
			                    } catch (e) {}

			                    if (decryptedHref && decryptedHref.indexOf('#') === -1) {
			                        // If we can't decrypt the href, it means we don't have the correct secondaryKey and we're in readOnly mode:
			                        // abort now, we won't be able to fix anything anyway
			                        continue;
			                    }

			                    var parsed = Hash.parsePadUrl(decryptedHref || el.roHref);
			                    var secret;

			                    // Clean invalid hash
			                    if (!parsed.hash) {
			                        debug("Removing an element in filesData with a invalid href.", el);
			                        toClean.push(id);
			                        continue;
			                    }
			                    // Clean invalid type
			                    if (!parsed.type) {
			                        debug("Removing an element in filesData with a invalid type.", el);
			                        toClean.push(id);
			                        continue;
			                    }

			                    // If we have an edit link, check the view link
			                    if (decryptedHref && parsed.hashData.type === "pad" && parsed.hashData.version) {
			                        if (parsed.hashData.mode === "view") {
			                            el.roHref = decryptedHref;
			                            delete el.href;
			                        } else if (!el.roHref) {
			                            secret = Hash.getSecrets(parsed.type, parsed.hash, el.password);
			                            el.roHref = '/' + parsed.type + '/#' + Hash.getViewHashFromKeys(secret);
			                        } else {
			                            var parsed2 = Hash.parsePadUrl(el.roHref);
			                            if (!parsed2.hash || !parsed2.type) {
			                                secret = Hash.getSecrets(parsed.type, parsed.hash, el.password);
			                                el.roHref = '/' + parsed.type + '/#' + Hash.getViewHashFromKeys(secret);
			                            }
			                        }
			                    }
			                    // v0 hashes don't support read-only
			                    if (parsed.hashData.version === 0) {
			                        delete el.roHref;
			                    }

			                    // Fix href
			                    if (decryptedHref && decryptedHref.slice(0,1) !== '/') {
			                        el.href = exp.cryptor.encrypt(Hash.getRelativeHref(decryptedHref));
			                    }
			                    // Fix creation time
			                    if (!el.ctime) { el.ctime = el.atime; }
			                    // Fix title
			                    if (!el.title) { el.title = exp.getDefaultName(parsed); }
			                    // Fix channel
			                    if (!el.channel) {
			                        try {
			                            if (!secret) {
			                                secret = Hash.getSecrets(parsed.type, parsed.hash, el.password);
			                            }
			                            el.channel = secret.channel;
			                            console.log(el);
			                            debug('Adding missing channel in filesData ', el.channel);
			                        } catch (e) {
			                            console.error(e);
			                        }
			                    }
			                    if (!Hash.isValidChannel(el.channel)) {
			                        // FIXME delete channel? replace with parsed.channel?
			                        console.error('Remove invalid channel', el.channel, el);
			                        // toClean.push(id);
			                    }

			                    if (!el.linked && ['sheet', 'doc', 'presentation'].includes(parsed.type) && !el.rtChannel) {
			                        missingRtChannel[el.channel] = el;
			                    }

			                    if ((loggedIn || config.testMode) && rootFiles.indexOf(id) === -1) {
			                        debug("An element in filesData was not in ROOT, TEMPLATE or TRASH.", id, el);
			                        var newName = Hash.createChannelId();
			                        root[newName] = id;
			                        continue;
			                    }
			                }
			                toClean.forEach(function (id) {
			                    spliceFileData(id);
			                });
			                // make sure that links are displayed at least once in your drive if you are going to keep them
			                var sd = files[STATIC_DATA];
			                var toCleanSD = [];
			                for (var id2 in sd) {
			                    id2 = Number(id2);
			                    var el2 = sd[id2];
			                    if (!el2 || typeof(el2) !== "object" || !el2.href) {
			                        toCleanSD.push(id2);
			                        continue;
			                    }
			                    if ((loggedIn || config.testMode) && rootFiles.indexOf(id2) === -1) {
			                        toCleanSD.push(id2);
			                        continue;
			                    }
			                }
			                var spliceSD = function (id) {
			                    if (readOnly) { return; }
			                    delete files[STATIC_DATA][id];
			                };
			                toCleanSD.forEach(spliceSD);
			            };
			            var fixSharedFolders = function () {
			                if (sharedFolder) { return; }
			                if (typeof(files[SHARED_FOLDERS]) !== "object") { debug("SHARED_FOLDER was not an object"); files[SHARED_FOLDERS] = {}; }
			                var sf = files[SHARED_FOLDERS];
			                var rootFiles = exp.getFiles([ROOT, TRASH]);
			                var root = exp.find([ROOT]);
			                var parsed /*, secret */, el;
			                for (var id in sf) {
			                    el = sf[id];
			                    id = Number(id);

			                    var href;
			                    try {
			                        href = el.href && ((el.href.indexOf('#') !== -1) ? el.href : exp.cryptor.decrypt(el.href));
			                    } catch (e) {}

			                    // Fix undefined hash
			                    parsed = Hash.parsePadUrl(href || el.roHref);
			                    if (!parsed || !parsed.hash || parsed.hash === "undefined") {
			                        delete sf[id];
			                        continue;
			                    }

			                    // Fix shared folder not displayed in root
			                    if (rootFiles.indexOf(id) === -1) {
			                        console.log('missing' + id);
			                        var newName = Hash.createChannelId();
			                        root[newName] = id;
			                    }
			                }
			            };
			            var fixSharedFoldersTemp = function () {
			                if (sharedFolder) { return; }
			                if (typeof(files[SHARED_FOLDERS_TEMP]) !== "object") {
			                    debug("SHARED_FOLDER_TEMP was not an object");
			                    files[SHARED_FOLDERS_TEMP] = {};
			                }
			                // Remove deprecated shared folder if they were already added back
			                var sft = files[SHARED_FOLDERS_TEMP];
			                var sf = files[SHARED_FOLDERS];
			                for (var id in sft) {
			                    if (sf[id]) {
			                        delete sft[id];
			                    }
			                }
			            };
			            var fixStaticData = function () {
			                if (!Util.isObject(files[STATIC_DATA])) {
			                    debug("STATIC_DATA was not an object");
			                    files[STATIC_DATA] = {};
			                }
			            };


			            var fixDrive = function () {
			                Object.keys(files).forEach(function (key) {
			                    if (key.slice(0,1) === '/') { delete files[key]; }
			                });
			            };

			            fixStaticData();
			            fixRoot();
			            fixTrashRoot();
			            fixTemplate();
			            fixFilesData();
			            fixDrive();
			            fixSharedFolders();
			            fixSharedFoldersTemp();

			            var ms = (+new Date() - t0) + 'ms';
			            if (JSON.stringify(files) !== before) {
			                debug("Your file system was corrupted. It has been cleaned so that the pads you visit can be stored safely.", ms);
			                return;
			            }
			            debug("File system was clean.", ms);
			        };

			        exp.getMissingRtChannel = () => {
			            const channels = missingRtChannel;
			            missingRtChannel = {};
			            if (readOnly) { return; }
			            if (!Object.keys(channels).length) { return; }
			            return channels;
			        };

			        exp.findMissingRtChannel = () => {
			            missingRtChannel = {};
			            exp.fixFiles();
			            return exp.getMissingRtChannel();
			        };

			        return exp;
			    };

			    return module;
			};

			if (module.exports) {
			    module.exports = factory(
			        requireCommonUtil(),
			        requireCommonHash(),
			        requireCommonRealtime()
			    );
			}

			})();
		} (userObjectSetter));
		return userObjectSetter.exports;
	}

	var hasRequiredUserObject;

	function requireUserObject () {
		if (hasRequiredUserObject) return userObject.exports;
		hasRequiredUserObject = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = (Util, Hash,
			                Constants, UOSetter, Crypto, Messages = {}) => {
			    let window = globalThis;
			    var module = {};

			    module.setCustomize = (data) => {
			        Messages = data.Messages;
			        UOSetter.setCustomize(data);
			    };

			    var ROOT = module.ROOT = "root";
			    var UNSORTED = module.UNSORTED = "unsorted";
			    var TRASH = module.TRASH = "trash";
			    var TEMPLATE = module.TEMPLATE = "template";
			    var SHARED_FOLDERS = module.SHARED_FOLDERS = "sharedFolders";
			    var SHARED_FOLDERS_TEMP = module.SHARED_FOLDERS_TEMP = "sharedFoldersTemp"; // Maybe deleted or new password
			    var FILES_DATA = module.FILES_DATA = Constants.storageKey;
			    var OLD_FILES_DATA = module.OLD_FILES_DATA = Constants.oldStorageKey;
			    var STATIC_DATA = module.STATIC_DATA = 'static';

			    // Create untitled documents when no name is given
			    var getLocaleDate = function () {
			        if (window.Intl && window.Intl.DateTimeFormat) {
			            var options = {weekday: "short", year: "numeric", month: "long", day: "numeric"};
			            return new window.Intl.DateTimeFormat(undefined, options).format(new Date());
			        }
			        return new Date().toString().split(' ').slice(0,4).join(' ');
			    };
			    module.getDefaultName = function (parsed) {
			        var type = parsed.type;
			        var name = (Messages.type)[type] + ' - ' + getLocaleDate();
			        return name;
			    };

			    var createCryptor = module.createCryptor = function (key) {
			        var cryptor = {};
			        if (!key) {
			            cryptor.encrypt = function (x) { return x; };
			            cryptor.decrypt = function (x) { return x; };
			            return cryptor;
			        }
			        try {
			            var c = Crypto.createEncryptor(key);
			            cryptor.encrypt = function (href) {
			                // Never encrypt blob href, they are always read-only
			                try {
			                    if (href.slice(0,7) === '/file/#') { return href; }
			                    return c.encrypt(href);
			                } catch (e) {
			                    return;
			                }
			            };
			            cryptor.decrypt = function (msg) {
			                try {
			                    return c.decrypt(msg);
			                } catch (e) {
			                    return;
			                }
			            };
			        } catch (e) {
			            console.error(e);
			        }
			        return cryptor;
			    };
			    module.getHref = function (pad, cryptor) {
			        if (pad.href && pad.href.indexOf('#') !== -1) {
			            // Href exists and is not encrypted: return href
			            return pad.href;
			        }
			        if (pad.href && cryptor) {
			            // Href exists and is encrypted
			            var d = cryptor.decrypt(pad.href);
			            // If we can decrypt, return the decrypted value, otherwise continue and return roHref
			            if (d && d.indexOf('#') !== -1) {
			                return d;
			            }
			        }
			        return pad.roHref;
			    };

			    module.reencrypt = function (oldKey, newKey, obj) {
			        if (!obj) { return void console.error("Nothing to reencrypt"); }
			        var oldCryptor = createCryptor(oldKey);
			        var newCryptor = createCryptor(newKey);
			        Object.keys(obj[FILES_DATA]).forEach(function (id) {
			            var data = obj[FILES_DATA][id] || {};
			            // If this pad has a visible href, encrypt it
			            // "&& data.roHref" is here to make sure this is not a "file"
			            if (data.href && data.roHref && !data.fileType) {
			                var _href = (data.href && data.href.indexOf('#') === -1) ? oldCryptor.decrypt(data.href) : data.href;
			                if (!_href) { return; }
			                data.href = newCryptor.encrypt(_href);
			            }
			        });
			        Object.keys(obj[SHARED_FOLDERS] || {}).forEach(function (id) {
			            var data = obj[SHARED_FOLDERS][id] || {};
			            // If this folder has a visible href, encrypt it
			            if (data.href) {
			                var _href = (data.href && data.href.indexOf('#') === -1) ? oldCryptor.decrypt(data.href) : data.href;
			                if (!_href) { return; }
			                data.href = newCryptor.encrypt(_href);
			            }
			        });
			        Object.keys(obj[SHARED_FOLDERS_TEMP] || {}).forEach(function (id) {
			            var data = obj[SHARED_FOLDERS_TEMP][id] || {};
			            // If this folder has a visible href, encrypt it
			            if (data.href) {
			                var _href = (data.href && data.href.indexOf('#') === -1) ? oldCryptor.decrypt(data.href) : data.href;
			                if (!_href) { return; }
			                data.href = newCryptor.encrypt(_href);
			            }
			        });
			    };

			    module.init = function (files, config) {
			        var exp = {};

			        exp.cryptor = createCryptor(config.editKey);

			        exp.setReadOnly = function (state, key) {
			            config.editKey = key;
			            exp.cryptor = createCryptor(key);
			            exp.cryptor.k = Math.random();
			            exp.readOnly = state;
			            if (exp._setReadOnly) {
			                // Change outer
			                exp._setReadOnly(state);
			            }
			        };
			        exp.readOnly = config.readOnly;
			        exp.reencrypt = module.reencrypt;

			        exp.getDefaultName = module.getDefaultName;

			        var sframeChan = config.sframeChan;

			        var NEW_FOLDER_NAME = Messages.fm_newFolder || 'New folder';
			        var NEW_FILE_NAME = Messages.fm_newFile || 'New file';

			        exp.ROOT = ROOT;
			        exp.STATIC_DATA = STATIC_DATA;
			        exp.UNSORTED = UNSORTED;
			        exp.TRASH = TRASH;
			        exp.TEMPLATE = TEMPLATE;
			        exp.SHARED_FOLDERS = SHARED_FOLDERS;
			        exp.SHARED_FOLDERS_TEMP = SHARED_FOLDERS_TEMP;
			        exp.FILES_DATA = FILES_DATA;
			        exp.OLD_FILES_DATA = OLD_FILES_DATA;

			        var sharedFolder = exp.sharedFolder = config.sharedFolder;
			        exp.id = config.id;

			        // Logging
			        var logging = function () {
			            console.debug.apply(console, arguments);
			        };
			        var log = exp.log = config.log || logging;
			        var logError = config.logError || logging;
			        var debug = exp.debug = config.debug || logging;

			        exp.fixFiles = function () {}; // Overriden by UOSetter

			        var error = exp.error = function() {
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "fixFiles",
			                    data: {}
			                }, function () {});
			            } else if (typeof (exp.fixFiles) === "function") {
			                exp.fixFiles();
			            }
			            console.error.apply(console, arguments);
			            exp.fixFiles();
			        };

			        if (config.outer) {
			            // Extend "exp" with methods used only outside of the iframe (requires access to store)
			            UOSetter.init(config, exp, files);
			        }


			        /*
			         * UTILS
			         */

			        exp.getStructure = function () {
			            var a = {};
			            a[ROOT] = {};
			            a[TRASH] = {};
			            a[FILES_DATA] = {};
			            a[TEMPLATE] = [];
			            a[SHARED_FOLDERS] = {};
			            return a;
			        };

			        var getHref = exp.getHref = function (pad) {
			            return module.getHref(pad, exp.cryptor);
			        };

			        var type = function (dat) {
			            return dat === null?  'null': Array.isArray(dat)?'array': typeof(dat);
			        };
			        exp.isValidDrive = function (obj) {
			            var base = exp.getStructure();
			            return typeof (obj) === "object" &&
			                    Object.keys(base).every(function (key) {
			                        return obj[key] && type(base[key]) === type(obj[key]);
			                    });
			        };

			        var getHrefArray = function () {
			            return [TEMPLATE];
			        };


			        var compareFiles = function (fileA, fileB) { return fileA === fileB; };

			        var isSharedFolder = exp.isSharedFolder = function (element) {
			            if (sharedFolder) { return false; } // No recursive shared folders
			            return Boolean(files[SHARED_FOLDERS] && files[SHARED_FOLDERS][element]);
			        };
			        var isFile = exp.isFile = function (element, allowStr) {
			            if (isSharedFolder(element)) { return false; }
			            return typeof(element) === "number" ||
			                    ((typeof(files[OLD_FILES_DATA]) !== "undefined" || allowStr)
			                        &&  typeof(element) === "string");
			        };
			        var isFolderData = exp.isFolderData = function (element) {
			            return typeof(element) === "object" && element.metadata === true;
			        };

			        exp.isReadOnlyFile = function (element) {
			            if (!isFile(element)) { return false; }
			            var data = exp.getFileData(element);
			            // undefined means this pad doesn't support read-only
			            if (!data.roHref) { return; }
			            return Boolean(data.roHref && !data.href);
			        };

			        exp.isStaticFile = function (element) {
			            return Boolean(files[STATIC_DATA] && files[STATIC_DATA][element]);
			        };

			        var isFolder = exp.isFolder = function (element) {
			            if (isFolderData(element)) { return false; }
			            return (typeof(element) === "object" && !element.channel) || isSharedFolder(element);
			        };
			        exp.isFolderEmpty = function (element) {
			            if (!isFolder(element)) { return false; }
			            // if the folder contains nothing, it's empty
			            if (Object.keys(element).length === 0) { return true; }
			            // or if it contains one thing and that thing is metadata
			            if (Object.keys(element).length === 1 && isFolderData(element[Object.keys(element)[0]])) { return true; }
			            return false;
			        };

			        exp.hasSubfolder = function (element, trashRoot) {
			            if (!isFolder(element)) { return false; }
			            var subfolder = 0;
			            var addSubfolder = function (el) {
			                subfolder += isFolder(el.element) ? 1 : 0;
			            };
			            for (var f in element) {
			                if (trashRoot) {
			                    if (Array.isArray(element[f])) {
			                        element[f].forEach(addSubfolder);
			                    }
			                } else {
			                    subfolder += isFolder(element[f]) ? 1 : 0;
			                }
			            }
			            return subfolder;
			        };

			        exp.hasFile = function (element, trashRoot) {
			            if (!isFolder(element)) { return false; }
			            var file = 0;
			            var addFile = function (el) {
			                file += isFile(el.element) ? 1 : 0;
			            };
			            for (var f in element) {
			                if (trashRoot) {
			                    if (Array.isArray(element[f])) {
			                        element[f].forEach(addFile);
			                    }
			                } else {
			                    file += isFile(element[f]) ? 1 : 0;
			                }
			            }
			            return file;
			        };

			        exp.hasFolderData = function (folder) {
			            for (var el in folder) {
			                if(isFolderData(folder[el])) {
			                    return true;
			                }
			            }
			        };

			        var hasSubSharedFolder = exp.hasSubSharedFolder = function (folder) {
			            for (var el in folder) {
			                if (isSharedFolder(folder[el])) {
			                    return true;
			                }
			                else if (isFolder(folder[el])) {
			                    if (hasSubSharedFolder(folder[el])) {
			                        return true;
			                    }
			                }
			            }
			            return false;
			        };

			        // Get data from AllFiles (Cryptpad_RECENTPADS)
			        var getFileData = exp.getFileData = function (file, editable) {
			            if (!file) { return; }
			            var link;
			            try {
			                link = (files[STATIC_DATA] || {})[file];
			            } catch (err) {
			                console.error(err);
			            }
			            if (link) {
			                var _link = editable ? link : Util.clone(link);
			                if (!editable) { _link.static = true; }
			                return _link;
			            }
			            var data;
			            try {
			                data = files[FILES_DATA][file] || {};
			            } catch (err) {
			                console.error(err);
			                data = {};
			            }
			            if (!editable) {
			                data = JSON.parse(JSON.stringify(data));
			                if (data.href && data.href.indexOf('#') === -1) {
			                    // Encrypted href: decrypt it if we can, otherwise remove it
			                    if (config.editKey) {
			                        try {
			                            data.href = exp.cryptor.decrypt(data.href);
			                        } catch (e) {
			                            delete data.href;
			                        }
			                    } else {
			                        delete data.href;
			                    }
			                }
			            }
			            return data;
			        };

			        exp.getFolderData = function (folder) {
			            for (var el in folder) {
			                if(isFolderData(folder[el])) {
			                    return folder[el];
			                }
			            }
			            return {};
			        };

			        // Data from filesData
			        var getTitle = exp.getTitle = function (file, type) {
			            if (isSharedFolder(file)) {
			                return '??';
			            }
			            var data = getFileData(file);
			            if (!data) {
			                error("unable to retrieve data about the requested file: ", file, data);
			                return;
			            }
			            // handle links
			            if (data.static) { return data.name; }
			            if (!file || !(data.href || data.roHref)) {
			                error("getTitle called with a non-existing file id: ", file, data);
			                return;
			            }
			            if (type === 'title') { return data.title; }
			            if (type === 'name') { return data.filename; }
			            return data.filename || data.title || NEW_FILE_NAME;
			        };

			        // PATHS

			        var comparePath = exp.comparePath = function (a, b) {
			            if (!a || !b || !Array.isArray(a) || !Array.isArray(b)) { return false; }
			            if (a.length !== b.length) { return false; }
			            var result = true;
			            var i = a.length - 1;
			            while (result && i >= 0) {
			                result = a[i] === b[i];
			                i--;
			            }
			            return result;
			        };

			        var isSubpath = exp.isSubpath = function (path, parentPath) {
			            var pathA = parentPath.slice();
			            var pathB = path.slice(0, pathA.length);
			            return comparePath(pathA, pathB);
			        };

			        var isPathIn = exp.isPathIn = function (path, categories) {
			            if (!categories) { return; }
			            var idx = categories.indexOf('hrefArray');
			            if (idx !== -1) {
			                categories.splice(idx, 1);
			                categories = categories.concat(getHrefArray());
			            }
			            return categories.some(function (c) {
			                return Array.isArray(path) && path[0] === c;
			            });
			        };

			        var isInTrashRoot = exp.isInTrashRoot = function (path) {
			            return path[0] === TRASH && path.length === 4;
			        };


			        // FIND

			        var findElement = function (root, pathInput) {
			            if (!pathInput) {
			                error("Invalid path:\n", pathInput, "\nin root\n", root);
			                return;
			            }
			            if (pathInput.length === 0) { return root; }
			            var path = pathInput.slice();
			            var key = path.shift();
			            if (typeof root[key] === "undefined") {
			                debug("Unable to find the key '" + key + "' in the root object provided:", root);
			                return;
			            }
			            return findElement(root[key], path);
			        };

			        var find = exp.find = function (path) {
			            return findElement(files, path);
			        };


			        // GET FILES

			        var getFilesRecursively = exp.getFilesRecursively = function (root, arr) {
			            arr = arr || [];
			            for (var e in root) {
			                if (isFile(root[e]) || isSharedFolder(root[e])) {
			                    if(arr.indexOf(root[e]) === -1) { arr.push(root[e]); }
			                } else if (!isFolderData(root[e])) {
			                    getFilesRecursively(root[e], arr);
			                }
			            }
			            return arr;
			        };
			        var _getFiles = {};
			        _getFiles['array'] = function (cat) {
			            if (!files[cat]) { files[cat] = []; }
			            return files[cat].slice();
			        };
			        getHrefArray().forEach(function (c) {
			            _getFiles[c] = function () { return _getFiles['array'](c); };
			        });
			        _getFiles['hrefArray'] = function () {
			            var ret = [];
			            if (sharedFolder) { return ret; }
			            getHrefArray().forEach(function (c) {
			                ret = ret.concat(_getFiles[c]());
			            });
			            return Util.deduplicateString(ret);
			        };
			        _getFiles[ROOT] = function () {
			            var ret = [];
			            getFilesRecursively(files[ROOT], ret);
			            return ret;
			        };
			        _getFiles[TRASH] = function () {
			            var root = files[TRASH];
			            var ret = [];
			            var addFiles = function (el) {
			                if (isFile(el.element) || isSharedFolder(el.element)) {
			                    if(ret.indexOf(el.element) === -1) { ret.push(el.element); }
			                } else {
			                    getFilesRecursively(el.element, ret);
			                }
			            };
			            for (var e in root) {
			                if (!Array.isArray(root[e])) {
			                    error("Trash contains a non-array element");
			                    return;
			                }
			                root[e].forEach(addFiles);
			            }
			            return ret;
			        };
			        _getFiles[OLD_FILES_DATA] = function () {
			            var ret = [];
			            if (!files[OLD_FILES_DATA]) { return ret; }
			            files[OLD_FILES_DATA].forEach(function (el) {
			                if (el.href && ret.indexOf(el.href) === -1) {
			                    ret.push(el.href);
			                }
			            });
			            return ret;
			        };
			        _getFiles[STATIC_DATA] = function () {
			            var ret = [];
			            if (!files[STATIC_DATA]) { return ret; }
			            return Object.keys(files[STATIC_DATA]).map(Number).filter(Boolean);
			        };
			        _getFiles[FILES_DATA] = function () {
			            var ret = [];
			            if (!files[FILES_DATA]) { return ret; }
			            return Object.keys(files[FILES_DATA]).map(Number).filter(Boolean);
			        };
			        _getFiles[SHARED_FOLDERS] = function () {
			            var ret = [];
			            if (!files[SHARED_FOLDERS]) { return ret; }
			            return Object.keys(files[SHARED_FOLDERS]).map(Number).filter(Boolean);
			        };
			        var getFiles = exp.getFiles = function (categories) {
			            var ret = [];
			            if (!categories || !categories.length) {
			                categories = [ROOT, 'hrefArray', TRASH, OLD_FILES_DATA, FILES_DATA, SHARED_FOLDERS];
			            }
			            categories.forEach(function (c) {
			                if (typeof _getFiles[c] === "function") {
			                    ret = ret.concat(_getFiles[c]());
			                }
			            });
			            return Util.deduplicateString(ret);
			        };

			        var getIdFromHref = exp.getIdFromHref = function (_href) {
			            var result;
			            var noPassword = function (str) {
			                if (!str) { return; }
			                var parsed = Hash.parsePadUrl(str);
			                return parsed.getUrl().replace(/\/p\/?/, '/');
			            };
			            var href = noPassword(_href);
			            getFiles([FILES_DATA]).some(function (id) {
			                if (noPassword(getHref(files[FILES_DATA][id])) === href ||
			                    noPassword(files[FILES_DATA][id].roHref) === href) {
			                    result = id;
			                    return true;
			                }
			            });
			            return result;
			        };

			        exp.getSFIdFromHref = function (_href) {
			            var result;
			            var noPassword = function (str) {
			                if (!str) { return; }
			                var parsed = Hash.parsePadUrl(str);
			                return parsed.getUrl().replace(/\/p\/?/, '/');
			            };
			            var href = noPassword(_href);
			            getFiles([SHARED_FOLDERS]).some(function (id) {
			                if (noPassword(getHref(files[SHARED_FOLDERS][id])) === href ||
			                    noPassword(files[SHARED_FOLDERS][id].roHref) === href) {
			                    result = id;
			                    return true;
			                }
			            });
			            return result;
			        };

			        // SEARCH
			        var _findFileInRoot = function (path, files) {
			            if (!isPathIn(path, [ROOT, TRASH])) { return []; }
			            files = Array.isArray(files) ? files : [files];
			            var paths = {};
			            var root = find(path);
			            var addPaths = function (p) {
			                Object.keys(p).forEach(file => {
			                    paths[file] ||= [];
			                    Array.prototype.push.apply(paths[file], p[file]);
			                });
			            };

			            if (isFile(root) || isSharedFolder(root)) {
			                files.some(file => {
			                    if (compareFiles(file, root)) {
			                        paths[file] ||= [];
			                        paths[file].push(path);
			                    }
			                });
			                return paths;
			            }
			            if (isFolder(root)) {
			                for (var e in root) {
			                    let nPath = path.slice();
			                    nPath.push(e);
			                    addPaths(_findFileInRoot(nPath, files));
			                }
			            }

			            return paths;
			        };
			        /*
			        exp.findFileInRoot = function (files) {
			            return _findFileInRoot([ROOT], files);
			        };
			        */
			        var _findFileInHrefArray = function (rootName, toFind) {
			            if (sharedFolder) { return {}; }
			            if (!files[rootName]) { return {}; }
			            var unsorted = files[rootName].slice();
			            var ret = {};
			            var i = -1;
			            toFind.forEach(file => {
			                while ((i = unsorted.indexOf(file, i+1)) !== -1){
			                    ret[file] ||= [];
			                    ret[file].push([rootName, i]);
			                }
			            });
			            return ret;
			        };
			        var _findFileInTrash = function (path, files) {
			            if (sharedFolder) { return []; }
			            var root = find(path);
			            var paths = {};
			            var addPaths = function (p) {
			                Object.keys(p).forEach(file => {
			                    paths[file] ||= [];
			                    Array.prototype.push.apply(paths[file], p[file]);
			                });
			            };
			            if (path.length === 1 && typeof(root) === 'object') {
			                Object.keys(root).forEach(function (key) {
			                    var arr = root[key];
			                    if (!Array.isArray(arr)) { return; }
			                    var nPath = path.slice();
			                    nPath.push(key);
			                    addPaths(_findFileInTrash(nPath, files));
			                });
			            }
			            if (path.length === 2) {
			                if (!Array.isArray(root)) { return []; }
			                root.forEach(function (el, i) {
			                    var nPath = path.slice();
			                    nPath.push(i);
			                    nPath.push('element');
			                    if (isFile(el.element)) {
			                        files.some(file => {
			                            if (compareFiles(file, el.element)) {
			                                paths[file] ||= [];
			                                paths[file].push(nPath);
			                            }
			                        });
			                        return;
			                    }
			                    addPaths(_findFileInTrash(nPath, files));
			                });
			            }
			            if (path.length >= 4) {
			                addPaths(_findFileInRoot(path, files));
			            }
			            return paths;
			        };
			        var findFiles = exp.findFiles = function (files) {
			            var rootpaths = _findFileInRoot([ROOT], files);
			            var templatepaths = _findFileInHrefArray(TEMPLATE, files);
			            var trashpaths = _findFileInTrash([TRASH], files);
			            let res = {};
			            files.forEach(file => { res[file] = []; });
			            [rootpaths, templatepaths, trashpaths].forEach(r => {
			                Object.keys(r).forEach(file => {
			                    res[file] ||= [];
			                    Array.prototype.push.apply(res[file], r[file]);
			                });
			            });
			            return res;
			        };
			        var findFile = exp.findFile = function (file) {
			            let res = findFiles([file]);
			            return res[file] || [];
			        };

			        // Get drive ids of files from their channel ids
			        exp.findChannels = function (channels, includeSharedFolders) {
			            var allFilesList = files[FILES_DATA];
			            var sfList = files[SHARED_FOLDERS];
			            var paths = [FILES_DATA];
			            if (includeSharedFolders) { paths.push(SHARED_FOLDERS); }
			            return getFiles(paths).filter(function (k) {
			                var data = allFilesList[k] || sfList[k] || {};
			                return channels.indexOf(data.channel) !== -1;
			            });
			        };

			        exp.search = function (value) {
			            if (typeof(value) !== "string") { return []; }
			            value = value.trim();
			            var res = [];
			            // Search title
			            var allFilesList = files[FILES_DATA];
			            var allSFList = files[SHARED_FOLDERS];
			            var lValue = value.toLowerCase();

			            // parse the search string into tags
			            var tags;
			            if (/^#/.test(lValue)) {
			                tags = [lValue.slice(1).trim()];
			            }

			            /* returns true if an entry's tags are at least a partial match for
			                one of the specified tags */
			            var containsSearchedTag = function (T) {
			                if (!tags) { return false; }
			                if (!T.length) { return false; }
			                T = T.map(function (t) { return t.toLowerCase(); });
			                return tags.some(function (tag) {
			                    return T.some(function (t) {
			                        return t === tag;
			                    });
			                });
			            };

			            getFiles([FILES_DATA, SHARED_FOLDERS]).forEach(function (id) {
			                var data = allFilesList[id] || allSFList[id];
			                if (!data) { return; }
			                if (Array.isArray(data.tags) && containsSearchedTag(data.tags)) {
			                    return void res.push(id);
			                }
			                var title = data.title || data.lastTitle;
			                if ((title && title.toLowerCase().indexOf(lValue) !== -1) ||
			                    (data.filename && data.filename.toLowerCase().indexOf(lValue) !== -1)) {
			                    res.push(id);
			                }
			            });

			            // Search Href
			            var href = Hash.getRelativeHref(value);
			            if (href) {
			                var id = getIdFromHref(href);
			                if (id) { res.push(id); }
			            }

			            res = Util.deduplicateString(res);

			            var ret = [];
			            res.forEach(function (l) {
			                //var paths = findFile(l);
			                ret.push({
			                    id: l,
			                    paths: findFile(l),
			                    data: exp.getFileData(l)
			                });
			            });

			            // find folders
			            var resFolders = [];
			            var findFoldersRec = function (folder, path) {
			                for (var key in folder) {
			                    if (isFolder(folder[key]) && !isSharedFolder(folder[key])) {
			                        if (key.toLowerCase().indexOf(lValue) !== -1) {
			                            resFolders.push({
			                                id: null,
			                                paths: [path.concat(key)],
			                                data: {
			                                    title: key
			                                }
			                            });
			                        }
			                        findFoldersRec(folder[key], path.concat(key));
			                    }
			                }
			            };
			            findFoldersRec(files[ROOT], [ROOT]);
			            resFolders = resFolders.sort(function (a, b) {
			                return a.data.title.toLowerCase() > b.data.title.toLowerCase();
			            });
			            ret = resFolders.concat(ret);

			            return ret;
			        };
			        exp.getRecentPads = function () {
			            var allFiles = files[FILES_DATA];
			            var sorted = Object.keys(allFiles).filter(function (a) { return allFiles[a]; })
			                .sort(function (a,b) {
			                    return allFiles[b].atime - allFiles[a].atime;
			                })
			                .map(function (str) { return Number(str); });
			            return sorted;
			        };
			        exp.getOwnedPads = function (edPub) {
			            var allFiles = files[FILES_DATA];
			            return Object.keys(allFiles).filter(function (id) {
			                return allFiles[id].owners && allFiles[id].owners.indexOf(edPub) !== -1;
			            }).map(function (k) { return Number(k); });
			        };

			        /**
			         * OPERATIONS
			         */

			        var getAvailableName = exp.getAvailableName = function (parentEl, name) {
			            if (typeof(parentEl[name]) === "undefined") { return name; }
			            var newName = name;
			            var i = 1;
			            while (typeof(parentEl[newName]) !== "undefined") {
			                newName = name + "_" + i;
			                i++;
			            }
			            return newName;
			        };

			        // MOVE
			        var move = exp.move = function (paths, newPath, cb) {
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "move",
			                    data: {
			                        paths: paths,
			                        newPath: newPath
			                    }
			                }, cb);
			            }
			            // Copy the elements to their new location
			            var toRemove = [];
			            var duplicateError = null;
			            paths.forEach(function (p) {
			                var parentPath = p.slice();
			                parentPath.pop();
			                if (comparePath(parentPath, newPath)) { return; }
			                if (isSubpath(newPath, p)) {
			                    log(Messages.fo_moveFolderToChildError);
			                    return;
			                }
			                // Try to copy, and if success, remove the element from the old location
			                var result = exp.copyElement(p.slice(), newPath);
			                if (result === true) {
			                    toRemove.push(p);
			                } else if (result && result.error === 'E_DUPLICATE_FOLDER_NAME') {
			                    if (!duplicateError) {
			                        duplicateError = result;
			                    }
			                }
			            });
			            exp.delete(toRemove, function (err) {
			                if (err || duplicateError) {
			                    return void cb(err || duplicateError);
			                }
			                if (typeof(cb) === "function") { cb(); }
			            });
			        };
			        exp.restore = function (path, cb) {
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "restore",
			                    data: {
			                        path: path
			                    }
			                }, cb);
			            }
			            if (!isInTrashRoot(path)) { return; }
			            var parentPath = path.slice();
			            parentPath.pop();
			            var oldPath = find(parentPath).path;
			            move([path], oldPath, cb);
			        };


			        // ADD
			        exp.addFolder = function (folderPath, name, cb) {
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "addFolder",
			                    data: {
			                        path: folderPath,
			                        name: name
			                    }
			                }, cb);
			            }
			            var parentEl = find(folderPath);
			            var requestedName = name || NEW_FOLDER_NAME;
			            var defaultFolderName = NEW_FOLDER_NAME;
			            if (requestedName !== defaultFolderName && typeof(parentEl[requestedName]) !== "undefined") {
			                return void cb({
			                    error: 'E_DUPLICATE_FOLDER_NAME',
			                    folderName: requestedName,
			                    message: Messages.fo_unavailableName
			                });
			            }
			            var folderName = getAvailableName(parentEl, requestedName);
			            parentEl[folderName] = {};
			            var newPath = folderPath.slice();
			            newPath.push(folderName);
			            cb({
			                newPath: newPath
			            });
			        };

			        // DELETE
			        // Permanently delete multiple files at once using a list of paths
			        // NOTE: We have to be careful when removing elements from arrays (trash root, unsorted or template)
			        exp.delete = function (paths, cb, nocheck) {
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "delete",
			                    data: {
			                        paths: paths,
			                        nocheck: nocheck,
			                    }
			                }, cb);
			            }
			            cb = cb || function () {};
			            exp.deleteMultiplePermanently(paths, nocheck, cb);
			            //if (typeof cb === "function") { cb(); }
			        };
			        exp.emptyTrash = function (cb) {
			            cb = cb || function () {};
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "emptyTrash"
			                }, cb);
			            }
			            files[TRASH] = {};
			            exp.checkDeletedFiles(cb);
			        };
			        exp.ownedInTrash = function (isOwned) {
			            return getFiles([TRASH]).map(function (id) {
			                var data = isSharedFolder(id) ? files[SHARED_FOLDERS][id] : exp.getFileData(id);
			                if (!data) { return; }
			                return isOwned(data.owners) ? data.channel : undefined;
			            }).filter(Boolean);
			        };

			        // RENAME
			        exp.rename = function (path, newName, cb) {
			            cb = cb || function () {};
			            if (sframeChan) {
			                return void sframeChan.query("Q_DRIVE_USEROBJECT", {
			                    cmd: "rename",
			                    data: {
			                        path: path,
			                        newName: newName
			                    }
			                }, cb);
			            }
			            if (path.length <= 1) {
			                logError('Renaming `root` is forbidden');
			                return;
			            }
			            // Copy the element path and remove the last value to have the parent path and the old name
			            var element = find(path);

			            // Folders
			            if (isFolder(element) && !isSharedFolder(element)) {
			                var parentPath = path.slice();
			                var oldName = parentPath.pop();
			                if (!newName || !newName.trim() || oldName === newName) { return; }
			                var parentEl = find(parentPath);
			                if (typeof(parentEl[newName]) !== "undefined") {
			                    if (typeof cb === "function") {
			                        return void cb({
			                            error: 'E_DUPLICATE_FOLDER_NAME',
			                            folderName: newName,
			                            message: Messages.fo_unavailableName
			                        });
			                    }
			                    return;
			                }
			                parentEl[newName] = element;
			                delete parentEl[oldName];
			                if (typeof cb === "function") { cb(); }
			                return;
			            }

			            // Files or Shared folder
			            var data;
			            if (isSharedFolder(element)) {
			                data = files[SHARED_FOLDERS][element];
			            } else {
			                data = files[FILES_DATA][element] || files[STATIC_DATA][element];
			            }
			            if (!data) { return; }
			            if (files[STATIC_DATA][element]) {
			                if (!newName || !newName.trim()) { return void cb(); }
			                data.name = newName;
			                cb();
			                return;
			            }
			            if (!newName || newName.trim() === "") {
			                delete data.filename;
			                if (typeof cb === "function") { cb(); }
			                return;
			            }
			            if (getTitle(element, 'name') === newName) { return; }
			            data.filename = newName;
			            if (typeof cb === "function") { cb(); }
			        };

			        // Tags
			        exp.getTagsList = function () {
			            var tags = {};
			            var data;
			            var pushTag = function (tag) {
			                tags[tag] = tags[tag] ? ++tags[tag] : 1;
			            };
			            for (var id in files[FILES_DATA]) {
			                data = files[FILES_DATA][id];
			                if (!data.tags || !Array.isArray(data.tags)) { continue; }
			                data.tags.forEach(pushTag);
			            }
			            return tags;
			        };

			        return exp;
			    };
			    return module;
			};

			if (module.exports) {
			    module.exports = factory(
			        requireCommonUtil(),
			        requireCommonHash(),
			        requireCommonConstants(),
			        requireUserObjectSetter(),
			        requireCrypto(),
			        undefined
			    );
			}

			})();
		} (userObject));
		return userObject.exports;
	}

	var userObjectExports = requireUserObject();
	var UserObject = /*@__PURE__*/getDefaultExportFromCjs(userObjectExports);

	var commonUtilExports = requireCommonUtil();
	var Util = /*@__PURE__*/getDefaultExportFromCjs(commonUtilExports);

	var loginBlock = {exports: {}};

	var httpCommand = {exports: {}};

	var nthen = {exports: {}};

	/*@flow*/

	var hasRequiredNthen;

	function requireNthen () {
		if (hasRequiredNthen) return nthen.exports;
		hasRequiredNthen = 1;
		(function (module) {
			/*
			 * Caleb James DeLisle
			 * Sat Mar 23 01:42:29 EDT 2013
			 * Public Domain or MIT License
			 */
			/*::
			type WaitFor_t = <F>(?F)=>(F);
			type NthenRet_t = { nThen: Nthen_t, orTimeout:((WaitFor_t)=>void, number)=>NthenRet_t };
			type Nthen_t = ((WaitFor_t)=>void)=>NthenRet_t;
			module.exports = */ (function() {
			var nThen /*:Nthen_t*/ = function(next) {
			    var funcs /*:Array<(WaitFor_t)=>void>*/ = [];
			    var timeouts = [];
			    var calls = 0;
			    var abort;
			    var waitFor = ((function(func) {
			        calls++;
			        return function() {
			            if (func) {
			                func.apply(null, arguments);
			            }
			            calls = (calls || 1) - 1;
			            while (!calls && funcs.length && !abort) {
			                funcs.shift()(waitFor);
			            }
			        };
			    }/*:any*/)/*:WaitFor_t*/);
			    waitFor.abort = function () {
			        timeouts.forEach(clearTimeout);
			        abort = 1;
			    };
			    var ret = {
			        nThen: function(next) {
			            if (!abort) {
			                if (!calls) {
			                    next(waitFor);
			                } else {
			                    funcs.push(next);
			                }
			            }
			            return ret;
			        },
			        orTimeout: function(func, milliseconds) {
			            if (abort) { return ret; }
			            if (!milliseconds) { throw Error("Must specify milliseconds to orTimeout()"); }
			            var cto;
			            var timeout = setTimeout(function() {
			                while (funcs.shift() !== cto) { }
			                func(waitFor);
			                calls = (calls || 1) - 1;
			                while (!calls && funcs.length) { funcs.shift()(waitFor); }
			            }, milliseconds);
			            funcs.push(cto = function() {
			                var idx = timeouts.indexOf(timeout);
			                if (idx > -1) {
			                    timeouts.splice(idx, 1);
			                    clearTimeout(timeout);
			                    return;
			                }
			                throw new Error('timeout not listed in array');
			            });
			            timeouts.push(timeout);
			            return ret;
			        }
			    };
			    return ret.nThen(next);
			};

			{ module.exports = nThen; }
			/*:: return nThen; */
			})();
		} (nthen));
		return nthen.exports;
	}

	var hasRequiredHttpCommand;

	function requireHttpCommand () {
		if (hasRequiredHttpCommand) return httpCommand.exports;
		hasRequiredHttpCommand = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = (nThen, Util, ApiConfig = {}, Nacl) => {

			    const getApiOrigin = function () {
			        if (!Object.keys(ApiConfig).length) { return; }
			        var url;
			        var unsafeOriginURL = new URL(ApiConfig.httpUnsafeOrigin);
			        try {
			            url = new URL(ApiConfig.websocketPath, ApiConfig.httpUnsafeOrigin);
			            url.protocol = unsafeOriginURL.protocol;
			            return url.origin;
			        } catch (err) {
			            console.error(err);
			            return ApiConfig.httpUnsafeOrigin;
			        }
			    };
			    var API_ORIGIN = getApiOrigin();

			    const setCustomize = data => {
			        ApiConfig = data.ApiConfig;
			        API_ORIGIN = getApiOrigin();
			    };

			    var clone = o => JSON.parse(JSON.stringify(o));
			    var randomToken = () => Util.encodeBase64(Nacl.randomBytes(24));
			    var postData = function (url, data, cb) {
			        var CB = Util.once(Util.mkAsync(cb));
			        fetch(url, {
			            method: 'POST',
			            headers: {
			                'Content-Type': 'application/json',
			            },
			            body: JSON.stringify(data),
			        }).then(response => {
			            if (response.ok) {

			                return void response.text().then(result => { CB(void 0, Util.tryParse(result)); }); // checkup error when using .json()
			                //return void response.json().then(result => { CB(void 0, result); });
			            }

			            response.json().then().then(result => {
			                CB(response.status, result);
			            });
			            //CB(response.status, response);
			        }).catch(error => {
			            CB(error);
			        });
			    };

			    var serverCommand = function (keypair, my_data, cb) {
			        var obj = clone(my_data);
			        obj.publicKey = Util.encodeBase64(keypair.publicKey);
			        obj.nonce = randomToken();
			        var href = new URL('/api/auth/', API_ORIGIN);
			        var txid, date;
			        nThen(function (w) {
			            // Tell the server we want to do some action
			            postData(href, obj, w((err, data) => {
			                if (err) {
			                    w.abort();
			                    console.error(err);
			                    // there might be more info here
			                    if (data) { console.error(data); }
			                    return void cb(err);
			                }

			                // if the requested action is valid, it responds with a txid and a nonce
			                // bundle all that up into an object, stringify it, and sign it.
			                // respond with an object: {sig, txid}
			                if (!data.date || !data.txid) {
			                    w.abort();
			                    return void cb('REQUEST_REJECTED');
			                }
			                txid = data.txid;
			                date = data.date;
			            }));
			        }).nThen(function (w) {
			            var copy = clone(obj);
			            copy.txid = txid;
			            copy.date = date;
			            var toSign = Util.decodeUTF8(JSON.stringify(copy));
			            var sig = Nacl.sign.detached(toSign, keypair.secretKey);
			            var encoded = Util.encodeBase64(sig);
			            var obj2 = {
			                sig: encoded,
			                txid: txid,
			            };
			            postData(href, obj2, w((err, data) => {
			                if (err) {
			                    w.abort();
			                    console.error(err);
			                    // there might be more info here
			                    if (data) { console.error(data); }
			                    return void cb("RESPONSE_REJECTED", data);
			                }
			                cb(void 0, data);
			            }));
			        });
			    };

			    serverCommand.setCustomize = setCustomize;

			    return serverCommand;
			};

			if (module.exports) {
			    module.exports = factory(
			        requireNthen(),
			        requireCommonUtil(),
			        undefined,
			        requireNaclFast()
			    );
			}

			})();
		} (httpCommand));
		return httpCommand.exports;
	}

	var hasRequiredLoginBlock;

	function requireLoginBlock () {
		if (hasRequiredLoginBlock) return loginBlock.exports;
		hasRequiredLoginBlock = 1;
		(function (module) {
			// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
			//
			// SPDX-License-Identifier: AGPL-3.0-or-later

			(() => {
			const factory = (Util, ApiConfig = {}, ServerCommand, Nacl) => {

			    var Block = {};

			    Block.setCustomize = data => {
			        ApiConfig = data.ApiConfig;
			        ServerCommand.setCustomize(data);
			    };

			    Block.join = Util.uint8ArrayJoin;

			    // publickey <base64 string>

			    // signature <base64 string>

			    // block <base64 string>

			    // [b64_public, b64_sig, b64_block [version, nonce, content]]

			    Block.seed = function () {
			        return Nacl.hash(Util.decodeUTF8('pewpewpew'));
			    };

			    // should be deterministic from a seed...
			    Block.genkeys = function (seed) {
			        if (!(seed instanceof Uint8Array)) {
			            throw new Error('INVALID_SEED_FORMAT');
			        }
			        if (!seed || typeof(seed.length) !== 'number' || seed.length < 64) {
			            throw new Error('INVALID_SEED_LENGTH');
			        }

			        var signSeed = seed.subarray(0, Nacl.sign.seedLength);
			        var symmetric = seed.subarray(Nacl.sign.seedLength,
			            Nacl.sign.seedLength + Nacl.secretbox.keyLength);

			        return {
			            sign: Nacl.sign.keyPair.fromSeed(signSeed), // 32 bytes
			            symmetric: symmetric, // 32 bytes ...
			        };
			    };

			    Block.keysToRPCFormat = function (keys) {
			        try {
			            var sign = keys.sign;
			            return {
			                edPrivate: Util.encodeBase64(sign.secretKey),
			                edPublic: Util.encodeBase64(sign.publicKey),
			            };
			        } catch (err) {
			            console.error(err);
			            return;
			        }
			    };

			    // (UTF8 content, keys object) => Uint8Array block
			    Block.encrypt = function (version, content, keys) {
			        var u8 = Util.decodeUTF8(content);
			        var nonce = Nacl.randomBytes(Nacl.secretbox.nonceLength);
			        return Block.join([
			            [0],
			            nonce,
			            Nacl.secretbox(u8, nonce, keys.symmetric)
			        ]);
			    };

			    // (uint8Array block) => payload object
			    Block.decrypt = function (u8_content, keys) {
			        // version is currently ignored since there is only one
			        var nonce = u8_content.subarray(1, 1 + Nacl.secretbox.nonceLength);
			        var box = u8_content.subarray(1 + Nacl.secretbox.nonceLength);

			        var plaintext = Nacl.secretbox.open(box, nonce, keys.symmetric);
			        try {
			            return JSON.parse(Util.encodeUTF8(plaintext));
			        } catch (e) {
			            console.error(e);
			            return;
			        }
			    };

			    // (Uint8Array block) => signature
			    Block.sign = function (ciphertext, keys) {
			        return Nacl.sign.detached(Nacl.hash(ciphertext), keys.sign.secretKey);
			    };

			    Block.serialize = function (content, keys) {
			        // encrypt the content
			        var ciphertext = Block.encrypt(0, content, keys);

			        // generate a detached signature
			        var sig = Block.sign(ciphertext, keys);

			        // serialize {publickey, sig, ciphertext}
			        return {
			            publicKey: Util.encodeBase64(keys.sign.publicKey),
			            signature: Util.encodeBase64(sig),
			            ciphertext: Util.encodeBase64(ciphertext),
			        };
			    };

			    Block.proveAncestor = function (O /* oldBlockKeys, N, newBlockKeys */) {
			        var u8_pub = Util.find(O, ['sign', 'publicKey']);
			        var u8_secret = Util.find(O, ['sign', 'secretKey']);
			        try {
			        // sign your old publicKey with your old privateKey
			            var u8_sig = Nacl.sign.detached(u8_pub, u8_secret);
			        // return an array with the sig and the pubkey
			            return JSON.stringify([u8_pub, u8_sig].map(Util.encodeBase64));
			        } catch (err) {
			            return void console.error(err);
			        }
			    };

			    var urlSafeB64 = function (u8) {
			        return Util.encodeBase64(u8).replace(/\//g, '-');
			    };

			    Block.getBlockUrl = function (keys) {
			        var publicKey = urlSafeB64(keys.sign.publicKey);
			        // 'block/' here is hardcoded because it's hardcoded on the server
			        // if we want to make CryptPad work in server subfolders, we'll need
			        // to update this path derivation
			        return (ApiConfig.fileHost || ApiConfig.httpUnsafeOrigin || window.location.origin)
			            + '/block/' + publicKey.slice(0, 2) + '/' +  publicKey;
			    };

			    Block.getBlockHash = function (keys) {
			        var absolute = Block.getBlockUrl(keys);
			        var symmetric = urlSafeB64(keys.symmetric);
			        return absolute + '#' + symmetric;
			    };

			    var decodeSafeB64 = function (b64) {
			        try {
			            return Util.decodeBase64(b64.replace(/\-/g, '/'));
			        } catch (e) {
			            console.error(e);
			            return;
			        }
			    };

			    Block.parseBlockHash = function (hash) {
			        if (typeof(hash) !== 'string') { return; }
			        var parts = hash.split('#');
			        if (parts.length !== 2) { return; }

			        try {
			            return {
			                href: parts[0],
			                keys: {
			                    symmetric: decodeSafeB64(parts[1]),
			                }
			            };
			        } catch (e) {
			            console.error(e);
			            return;
			        }
			    };

			    Block.checkRights = function (data, _cb) {
			        const cb = Util.mkAsync(_cb);
			        const { blockKeys, auth } = data;

			        var command = 'MFA_CHECK';
			        if (auth && auth.type) { command = `${auth.type.toUpperCase()}_` + command; }

			        ServerCommand(blockKeys.sign, {
			            command: command,
			            auth: auth && auth.data
			        }, cb);
			    };
			    Block.writeLoginBlock = function (data, cb) {
			        const { content, blockKeys, oldBlockKeys, auth, pw, session, token, userData } = data;

			        var command = 'WRITE_BLOCK';
			        if (auth && auth.type) { command = `${auth.type.toUpperCase()}_` + command; }

			        var block = Block.serialize(JSON.stringify(content), blockKeys);
			        block.auth = auth && auth.data;
			        block.hasPassword = pw;
			        block.registrationProof = oldBlockKeys && Block.proveAncestor(oldBlockKeys);
			        if (token) { block.inviteToken = token; }
			        if (userData) { block.userData = userData; }

			        ServerCommand(blockKeys.sign, {
			            command: command,
			            content: block,
			            session: session // sso session
			        }, cb);
			    };
			    Block.removeLoginBlock = function (data, cb) {
			        const { reason, blockKeys, auth, edPublic } = data;

			        var command = 'REMOVE_BLOCK';
			        if (auth && auth.type) { command = `${auth.type.toUpperCase()}_` + command; }

			        ServerCommand(blockKeys.sign, {
			            command: command,
			            auth: auth && auth.data,
			            edPublic: edPublic,
			            reason: reason
			        }, cb);
			    };

			    Block.updateSSOBlock = function (data, cb) {
			        const { blockKeys, oldBlockKeys, hasPassword } = data;
			        var oldProof = oldBlockKeys && Block.proveAncestor(oldBlockKeys);

			        ServerCommand(blockKeys.sign, {
			            command: 'SSO_UPDATE_BLOCK',
			            ancestorProof: oldProof,
			            hasPassword
			        }, cb);

			    };

			    return Block;
			};

			if (module.exports) {
			    module.exports = factory(
			        requireCommonUtil(),
			        undefined,
			        requireHttpCommand(),
			        requireNaclFast()
			    );
			}

			})();
		} (loginBlock));
		return loginBlock.exports;
	}

	var loginBlockExports = requireLoginBlock();
	var Block = /*@__PURE__*/getDefaultExportFromCjs(loginBlockExports);

	var fileCrypto;
	var hasRequiredFileCrypto;

	function requireFileCrypto () {
		if (hasRequiredFileCrypto) return fileCrypto;
		hasRequiredFileCrypto = 1;
		// SPDX-FileCopyrightText: 2023 XWiki CryptPad Team <contact@cryptpad.org> and contributors
		//
		// SPDX-License-Identifier: AGPL-3.0-or-later

		var factory = function (Util, Nacl) {
		    //var PARANOIA = true;

		    var plainChunkLength = 128 * 1024;
		    var cypherChunkLength = 131088;

		    var computeEncryptedSize = function (bytes, meta) {
		        var metasize = Util.decodeUTF8(JSON.stringify(meta)).length;
		        var chunks = Math.ceil(bytes / plainChunkLength);
		        return metasize + 18 + (chunks * 16) + bytes;
		    };

		    var encodePrefix = function (p) {
		        return [
		            65280, // 255 << 8
		            255,
		        ].map(function (n, i) {
		            return (p & n) >> ((1 - i) * 8);
		        });
		    };
		    var decodePrefix = function (A) {
		        return (A[0] << 8) | A[1];
		    };

		    var slice = function (A) {
		        return Array.prototype.slice.call(A);
		    };

		    var createNonce = function () {
		        return new Uint8Array(new Array(24).fill(0));
		    };

		    // New version of "increment" from @ansuz
		    const increment = N => {
		        // start from the last element directly without relying on confusing post-decrement behaviour
		        let l = N.length - 1;
		        while (l >= 0) {
		            // increment the least significant byte unless it's already at its maximum
		            if (N[l] !== 255) {
		                N[l] += 1;
		                return;
		            }
		            // if the loop reaches the most significant byte and the above block fails to return
		            // then the nonce's state-space has been exhausted
		            if (l === 0) {
		                throw new Error("E_NONCE_TOO_LARGE");
		            }
		            // otherwise reset the lesser bytes to zero
		            N[l] = 0;
		            // and proceed to the next more significant byte
		            l -= 1;
		        }
		        // the loop body will never be executed if a zero-length nonce is supplied
		        // this handles that case
		        throw new Error("E_EMPTY_NONCE");
		    };

		    var joinChunks = function (chunks) {
		        return new Blob(chunks);
		    };

		    var decrypt = function (u8, key, done, progress) {
		        var MAX = u8.length;
		        var _progress = function (offset) {
		            if (typeof(progress) !== 'function') { return; }
		            progress(Math.min(1, offset / MAX));
		        };

		        var nonce = createNonce();
		        var i = 0;

		        var prefix = u8.subarray(0, 2);
		        var metadataLength = decodePrefix(prefix);

		        var res = {
		            metadata: undefined,
		        };

		        var cancelled = false;
		        var cancel = function () {
		            cancelled = true;
		        };

		        var metaBox = new Uint8Array(u8.subarray(2, 2 + metadataLength));

		        var metaChunk = Nacl.secretbox.open(metaBox, nonce, key);
		        increment(nonce);

		        try {
		            res.metadata = JSON.parse(Util.encodeUTF8(metaChunk));
		        } catch (e) {
		            return window.setTimeout(function () {
		                done('E_METADATA_DECRYPTION');
		            });
		        }

		        if (!res.metadata) {
		            return void setTimeout(function () {
		                done('NO_METADATA');
		            });
		        }

		        var takeChunk = function (cb) {
		            setTimeout(function () {
		                var start = i * cypherChunkLength + 2 + metadataLength;
		                var end = start + cypherChunkLength;
		                i++;
		                var box = new Uint8Array(u8.subarray(start, end));

		                // decrypt the chunk
		                var plaintext = Nacl.secretbox.open(box, nonce, key);
		                increment(nonce);

		                if (!plaintext) { return cb('DECRYPTION_ERROR'); }

		                _progress(end);
		                cb(void 0, plaintext);
		            });
		        };

		        var chunks = [];

		        var again = function () {
		            if (cancelled) { return; }
		            takeChunk(function (e, plaintext) {
		                if (e) {
		                    return setTimeout(function () {
		                        done(e);
		                    });
		                }
		                if (plaintext) {
		                    if ((2 + metadataLength + i * cypherChunkLength) < u8.length) { // not done
		                        chunks.push(plaintext);
		                        return setTimeout(again);
		                    }
		                    chunks.push(plaintext);
		                    res.content = joinChunks(chunks);
		                    return done(void 0, res);
		                }
		                done('UNEXPECTED_ENDING');
		            });
		        };

		        again();

		        return {
		            cancel: cancel
		        };
		    };

		    // metadata
		    /* { filename: 'raccoon.jpg', type: 'image/jpeg' } */
		    var encrypt = function (u8, metadata, key) {
		        var nonce = createNonce();

		        // encode metadata
		        var plaintext = Util.decodeUTF8(JSON.stringify(metadata));

		        // if metadata is too large, drop the thumbnail.
		        if (plaintext.length > 65535) {
		            var temp = JSON.parse(JSON.stringify(metadata));
		            delete temp.thumbnail;
		            plaintext = Util.decodeUTF8(JSON.stringify(temp));
		        }

		        var i = 0;

		        var state = 0;
		        var next = function (cb) {
		            if (state === 2) { return void setTimeout(cb); }

		            var start;
		            var end;
		            var part;
		            var box;

		            if (state === 0) { // metadata...
		                part = new Uint8Array(plaintext);
		                box = Nacl.secretbox(part, nonce, key);
		                increment(nonce);

		                if (box.length > 65535) {
		                    return void cb('METADATA_TOO_LARGE');
		                }
		                var prefixed = new Uint8Array(encodePrefix(box.length)
		                    .concat(slice(box)));
		                state++;

		                return void setTimeout(function () {
		                    cb(void 0, prefixed);
		                });
		            }

		            // encrypt the rest of the file...
		            start = i * plainChunkLength;
		            end = start + plainChunkLength;

		            part = u8.subarray(start, end);
		            box = Nacl.secretbox(part, nonce, key);
		            increment(nonce);
		            i++;

		            // regular data is done
		            if (i * plainChunkLength >= u8.length) { state = 2; }

		            setTimeout(function () {
		                cb(void 0, box);
		            });
		        };

		        return next;
		    };

		    return {
		        decrypt: decrypt,
		        encrypt: encrypt,
		        joinChunks: joinChunks,
		        computeEncryptedSize: computeEncryptedSize,
		    };
		};

		fileCrypto = factory(
		    requireCommonUtil(),
		    requireNaclFast()
		);
		return fileCrypto;
	}

	var fileCryptoExports = requireFileCrypto();
	var FileCrypto = /*@__PURE__*/getDefaultExportFromCjs(fileCryptoExports);

	const resolveDriveFolderPath = (userObject, path) => {
	    if (path === undefined) { return [userObject.ROOT]; }
	    if (!Array.isArray(path) || path.some(segment => typeof segment !== 'string' || !segment)) {
	        throw new TypeError('path must be an array of non-empty folder names');
	    }

	    const resolvedPath = [userObject.ROOT];
	    for (const segment of path) {
	        const parent = userObject.find(resolvedPath);
	        if (!userObject.isFolder(parent) || userObject.isSharedFolder(parent)) {
	            throw new Error('Upload path does not point to a personal drive folder');
	        }
	        if (!Object.prototype.hasOwnProperty.call(parent, segment)) {
	            throw new Error('Upload folder not found: ' + segment);
	        }
	        const folder = parent[segment];
	        if (!userObject.isFolder(folder) || userObject.isSharedFolder(folder)) {
	            throw new Error('Upload path segment is not a personal drive folder: ' + segment);
	        }
	        resolvedPath.push(segment);
	    }
	    return resolvedPath;
	};

	const toError = err => {
	    if (err instanceof Error) { return err; }
	    return new Error(typeof err === 'string' ? err : JSON.stringify(err));
	};

	const requireString = (value, name) => {
	    if (typeof value !== 'string' || !value.trim()) {
	        throw new TypeError(name + ' must be a non-empty string');
	    }
	    return value.trim();
	};

	const requireSigningPublicKey = value => {
	    const key = requireString(value, 'publicKey');
	    let decoded;
	    try {
	        decoded = Util.decodeBase64(key);
	    } catch (err) {
	        throw new TypeError('publicKey must be a 32-byte base64 Ed25519 public key', {cause: err});
	    }
	    if (decoded.length !== 32) {
	        throw new TypeError('publicKey must be a 32-byte base64 Ed25519 public key');
	    }
	    return key;
	};

	const request = (pinpad, cmd, data = {}) => new Promise((resolve, reject) => {
	    pinpad.adminRpc({cmd, data}, (err, response) => {
	        if (err) { return reject(toError(err)); }
	        if (response?.error) { return reject(toError(response.error)); }
	        resolve(response);
	    });
	});

	const createAdminApi = (pinpad, origin, assertOpen) => {
	    const listCustomStoragePlans = async () => {
	        assertOpen();
	        const response = await request(pinpad, 'GET_LIMITS');
	        const plans = Array.isArray(response) ? response[0] : undefined;
	        if (!plans || typeof plans !== 'object' || Array.isArray(plans)) {
	            throw new Error('CryptPad returned an invalid storage-plan list');
	        }
	        return plans;
	    };

	    return {
	        listCustomStoragePlans,
	        async getCustomStoragePlan(accountKey) {
	            assertOpen();
	            const key = requireString(accountKey, 'accountKey');
	            const plans = await listCustomStoragePlans();
	            return Object.prototype.hasOwnProperty.call(plans, key) ? plans[key] : undefined;
	        },

	        async setCustomStoragePlan(accountKey, {limitBytes, note = ''} = {}) {
	            assertOpen();
	            const key = requireString(accountKey, 'accountKey');
	            if (!Number.isSafeInteger(limitBytes) || limitBytes < 0) {
	                throw new TypeError('limitBytes must be a non-negative safe integer');
	            }
	            if (typeof note !== 'string') {
	                throw new TypeError('note must be a string');
	            }
	            await request(pinpad, 'ADMIN_DECREE', [
	                'SET_QUOTA',
	                [key, {limit: limitBytes, note: note.trim(), plan: 'custom'}],
	            ]);
	        },

	        async removeCustomStoragePlan(accountKey) {
	            assertOpen();
	            const key = requireString(accountKey, 'accountKey');
	            await request(pinpad, 'ADMIN_DECREE', ['RM_QUOTA', [key]]);
	        },

	        async promoteToAdmin({username, publicKey} = {}) {
	            assertOpen();
	            const name = requireString(username, 'username');
	            const key = requireSigningPublicKey(publicKey);
	            const serializedKey = Hash.getPublicSigningKeyString(origin, name, key);
	            await request(pinpad, 'ADMIN_DECREE', ['ADD_ADMIN_KEY', [serializedKey]]);
	        },

	        async removeAdmin(publicKey) {
	            assertOpen();
	            const key = requireSigningPublicKey(publicKey);
	            await request(pinpad, 'ADMIN_DECREE', ['RM_ADMIN_KEY', [key]]);
	        },
	    };
	};

	const validatePath = (userObject, path, label) => {
	    if (!Array.isArray(path) || path.length < 2 ||
	        path[0] !== userObject.ROOT ||
	        path.some(segment => typeof segment !== 'string' || !segment)) {
	        throw new TypeError(label + ' must be a drive path array starting with "root"');
	    }

	    let parent = userObject.find([userObject.ROOT]);
	    for (const segment of path.slice(1, -1)) {
	        if (!userObject.isFolder(parent) || userObject.isSharedFolder(parent) ||
	            !Object.prototype.hasOwnProperty.call(parent, segment)) {
	            throw new Error(label + ' contains a missing or unsupported folder: ' + segment);
	        }
	        parent = parent[segment];
	    }
	    if (!userObject.isFolder(parent) || userObject.isSharedFolder(parent) ||
	        !Object.prototype.hasOwnProperty.call(parent, path[path.length - 1])) {
	        throw new Error(label + ' does not identify an item in an existing personal folder');
	    }

	    return {parent, item: parent[path[path.length - 1]]};
	};

	const validateFolderPath = (userObject, path) => {
	    if (!Array.isArray(path) || path.length < 1 ||
	        path[0] !== userObject.ROOT ||
	        path.some(segment => typeof segment !== 'string' || !segment)) {
	        throw new TypeError('destinationPath must be a drive folder path starting with "root"');
	    }
	    let folder = userObject.find([userObject.ROOT]);
	    for (const segment of path.slice(1)) {
	        if (!userObject.isFolder(folder) || userObject.isSharedFolder(folder) ||
	            !Object.prototype.hasOwnProperty.call(folder, segment)) {
	            throw new Error('destinationPath contains a missing or unsupported folder: ' + segment);
	        }
	        folder = folder[segment];
	    }
	    if (!userObject.isFolder(folder) || userObject.isSharedFolder(folder)) {
	        throw new Error('destinationPath must identify a personal drive folder');
	    }
	    return folder;
	};

	const runUserObjectOperation = (userObject, method, args) => new Promise((resolve, reject) => {
	    userObject[method](...args, err => {
	        if (err) {
	            const message = err instanceof Error ? err.message :
	                typeof err === 'string' ? err : err.error || JSON.stringify(err);
	            return reject(new Error(message));
	        }
	        resolve();
	    });
	});

	const moveDriveItem = async (userObject, fromPath, destinationPath) => {
	    const {item} = validatePath(userObject, fromPath, 'fromPath');
	    validateFolderPath(userObject, destinationPath);
	    if (userObject.isSharedFolder(item)) {
	        throw new Error('Moving shared folders is not supported');
	    }
	    if (!userObject.isFolder(item) && !userObject.isFile(item)) {
	        throw new Error('fromPath must identify a file or personal folder');
	    }
	    if (userObject.isFolder(item) && destinationPath.length >= fromPath.length &&
	        fromPath.every((segment, index) => destinationPath[index] === segment)) {
	        throw new Error('A folder cannot be moved into itself or one of its descendants');
	    }
	    await runUserObjectOperation(userObject, 'move', [[fromPath.slice()], destinationPath.slice()]);
	};

	const deleteDriveFile = async (userObject, path) => {
	    const {item} = validatePath(userObject, path, 'path');
	    if (!userObject.isFile(item)) {
	        throw new Error('path must identify a file');
	    }
	    await runUserObjectOperation(userObject, 'delete', [[path.slice()]]);
	};

	const createDriveFolder = async (userObject, path, name) => {
	    validateFolderPath(userObject, path);
	    if (typeof name !== 'string' || !name.trim()) {
	        throw new TypeError('name must be a non-empty string');
	    }

	    return new Promise((resolve, reject) => {
	        userObject.addFolder(path.slice(), name, result => {
	            if (result?.error) {
	                const message = result.message || result.error;
	                return reject(new Error(message));
	            }
	            if (!Array.isArray(result?.newPath)) {
	                return reject(new Error('CryptPad did not return the created folder path'));
	            }
	            resolve(result.newPath.slice());
	        });
	    });
	};

	const downloadDriveFile = async (userObject, path, origin, fileHost) => {
	    const {item} = validatePath(userObject, path, 'path');
	    if (!userObject.isFile(item)) {
	        throw new Error('path must identify a file');
	    }

	    const fileData = userObject.getFileData(item);
	    const href = fileData && userObject.getHref(fileData);
	    const parsed = Hash.parsePadUrl(href);
	    if (parsed.type !== 'file' || !parsed.hash) {
	        throw new Error('The drive item does not contain a valid CryptPad file link');
	    }
	    const secret = Hash.getSecrets('file', parsed.hash);
	    if (!secret?.channel || !secret.keys?.cryptKey) {
	        throw new Error('Unable to derive the CryptPad file decryption key');
	    }

	    const url = new URL(Hash.getBlobPathFromHex(secret.channel), fileHost || origin);
	    const response = await fetch(url);
	    if (!response.ok) {
	        throw new Error('File download failed (HTTP ' + response.status + ')');
	    }
	    const encrypted = new Uint8Array(await response.arrayBuffer());
	    const decrypted = await new Promise((resolve, reject) => {
	        FileCrypto.decrypt(encrypted, secret.keys.cryptKey, (err, result) => {
	            if (err) { return reject(new Error('Unable to decrypt CryptPad file: ' + err)); }
	            resolve(result);
	        });
	    });

	    const name = decrypted.metadata.name || fileData.filename || fileData.title || path[path.length - 1];
	    const type = decrypted.metadata.type || fileData.fileType || 'application/octet-stream';
	    return new File([decrypted.content], name, {type});
	};

	const requiredBytes = 192;

	const promiseCall = (fn, context, args) => new Promise((resolve, reject) => {
	    fn.apply(context, args.concat((err, result) => {
	        if (err) { return reject(new Error(typeof err === 'string' ? err : JSON.stringify(err))); }
	        resolve(result);
	    }));
	});

	const deriveBytes = (username, password) => new Promise(resolve => {
	    Credential.deriveFromPassphrase(username, password, requiredBytes, resolve);
	});

	const allocateAccount = bytes => {
	    const consume = Credential.dispenser(bytes);
	    const encryptionSeed = consume(18);
	    const channelSeed = consume(16);
	    const curveSeed = consume(32);
	    const curvePair = nacl.box.keyPair.fromSecretKey(new Uint8Array(curveSeed));
	    const edSeed = consume(32);
	    const blockKeys = Block.genkeys(new Uint8Array(consume(64)));
	    const signingPair = nacl.sign.keyPair.fromSeed(new Uint8Array(edSeed));
	    const keys = Crypto.createEditCryptor(null, encryptionSeed);
	    keys.editKeyStr = keys.editKeyStr.replace(/\//g, '-');
	    const channelHex = Util.uint8ArrayToHex(channelSeed);
	    const channel64 = Util.hexToBase64(channelHex);

	    return {
	        blockKeys,
	        channelHex,
	        curvePrivate: Util.encodeBase64(curvePair.secretKey),
	        curvePublic: Util.encodeBase64(curvePair.publicKey),
	        edPrivate: Util.encodeBase64(signingPair.secretKey),
	        edPublic: Util.encodeBase64(signingPair.publicKey),
	        keys,
	        userHash: '/1/edit/' + [channel64, keys.editKeyStr].join('/') + '/',
	    };
	};

	const getLoginOptions = (blockInfo, allocated) => {
	    if (!blockInfo) {
	        return {
	            channelHex: allocated.channelHex,
	            keys: allocated.keys,
	            edPublic: allocated.edPublic,
	            userHash: allocated.userHash,
	        };
	    }
	    const parsed = Hash.getSecrets('pad', blockInfo.User_hash);
	    return {
	        channelHex: parsed.channel,
	        keys: parsed.keys,
	        edPublic: blockInfo.edPublic,
	        userHash: blockInfo.User_hash,
	    };
	};

	const connectAccountChannel = (loginOptions, websocketUrl) => new Promise((resolve, reject) => {
	    const realtime = Listmap.create({
	        websocketURL: websocketUrl,
	        channel: loginOptions.channelHex,
	        data: {},
	        validateKey: loginOptions.keys.validateKey,
	        crypto: Crypto.createEncryptor(loginOptions.keys),
	        logLevel: 1,
	        classic: true,
	        ChainPad,
	        owners: [loginOptions.edPublic],
	    });
	    let settled = false;
	    const finish = (err, value) => {
	        if (settled) { return; }
	        settled = true;
	        if (err) {
	            realtime.network?.disconnect();
	            reject(err instanceof Error ? err : new Error(String(err)));
	            return;
	        }
	        resolve(value);
	    };
	    realtime.proxy.on('ready', () => setTimeout(() => finish(null, realtime), 0))
	        .on('error', info => finish(info.type || info.error || 'E_ACCOUNT_LOAD'))
	        .on('disconnect', () => finish('E_DISCONNECT'));
	});

	const readAccountBlock = async (url, sessionToken, blockKeys) => {
	    const headers = {};
	    if (sessionToken) { headers.authorization = 'Bearer ' + sessionToken; }
	    const response = await fetch(url, {
	        method: 'GET',
	        credentials: 'include',
	        headers,
	    });
	    if (response.status === 404) {
	        const error = await response.json().catch(() => undefined);
	        if (error?.reason) { throw new Error('Account block unavailable: ' + error.reason); }
	        return undefined;
	    }
	    if (!response.ok) {
	        if (response.status === 401) {
	            throw new Error(sessionToken ? 'Session token rejected or expired' :
	                'This account requires a session token');
	        }
	        throw new Error('Unable to retrieve account block (HTTP ' + response.status + ')');
	    }
	    const encrypted = new Uint8Array(await response.arrayBuffer());
	    const block = Block.decrypt(encrypted, blockKeys);
	    if (!block || typeof block.User_hash !== 'string') {
	        throw new Error('Invalid or undecryptable account block');
	    }
	    return block;
	};

	const command = async (origin, keyPair, payload) => {
	    const endpoint = new URL('/api/auth/', origin);
	    const request = JSON.parse(JSON.stringify(payload));
	    request.publicKey = Util.encodeBase64(keyPair.publicKey);
	    request.nonce = Util.encodeBase64(nacl.randomBytes(24));

	    const post = async data => {
	        const response = await fetch(endpoint, {
	            method: 'POST',
	            headers: {'Content-Type': 'application/json'},
	            body: JSON.stringify(data),
	        });
	        const body = await response.json();
	        if (!response.ok) { throw new Error(body.error || 'CryptPad command rejected'); }
	        return body;
	    };

	    const challenge = await post(request);
	    if (!challenge.date || !challenge.txid) {
	        throw new Error('CryptPad returned an invalid command challenge');
	    }
	    const signedRequest = Object.assign({}, request, {
	        txid: challenge.txid,
	        date: challenge.date,
	    });
	    const signature = nacl.sign.detached(
	        Util.decodeUTF8(JSON.stringify(signedRequest)),
	        keyPair.secretKey
	    );
	    return post({
	        sig: Util.encodeBase64(signature),
	        txid: challenge.txid,
	    });
	};

	const getBlockUrl = (origin, keys, fileHost) => {
	    const key = Util.encodeBase64(keys.sign.publicKey).replace(/\//g, '-');
	    return new URL('/block/' + key.slice(0, 2) + '/' + key, fileHost || origin).href;
	};

	const clone = value => JSON.parse(JSON.stringify(value));

	const connect = async (config, credentials, allowEmptyPassword) => {
	    const username = credentials.username;
	    const password = credentials.password;
	    const token = credentials.sessionToken;
	    if (typeof username !== 'string' || !username.trim()) {
	        throw new Error('A username is required');
	    }
	    if (typeof password !== 'string' || (!password && !allowEmptyPassword)) {
	        throw new Error('A CryptPad password is required');
	    }
	    if (token && typeof token !== 'string') {
	        throw new Error('sessionToken must be a bearer token string');
	    }

	    const serverUrl = new URL(config.serverUrl);
	    if (!['http:', 'https:'].includes(serverUrl.protocol)) {
	        throw new Error('serverUrl must use HTTP or HTTPS');
	    }
	    const origin = serverUrl.origin;
	    const fileHost = config.fileHost ? new URL(config.fileHost).origin : undefined;
	    const loginSalt = credentials.loginSalt ?? config.loginSalt ?? '';
	    if (typeof loginSalt !== 'string') { throw new Error('loginSalt must be a string'); }
	    Credential.setCustomize({AppConfig: {loginSalt}});
	    const allocated = allocateAccount(await deriveBytes(username.trim().toLowerCase(), password));
	    const blockUrl = getBlockUrl(origin, allocated.blockKeys, fileHost);
	    const blockInfo = await readAccountBlock(blockUrl, token, allocated.blockKeys);
	    const loginOptions = getLoginOptions(blockInfo, allocated);
	    NetworkConfig.setCustomize({ApiConfig: {websocketPath: config.websocketPath}});
	    const websocketUrl = config.websocketUrl || NetworkConfig.getWebsocketURL(origin);
	    const accountRealtime = await connectAccountChannel(loginOptions, websocketUrl);
	    const accountProxy = accountRealtime.proxy;
	    const hasAccountData = Object.keys(accountProxy).some(key => key !== '_events' && key !== 'on');
	    if (!hasAccountData) {
	        accountRealtime.network?.disconnect();
	        throw new Error('No account found for these credentials');
	    }
	    if (!blockInfo && accountProxy[Constants.deprecatedKey]) {
	        accountRealtime.network?.disconnect();
	        throw new Error('This legacy account has been deprecated');
	    }

	    const driveProxy = accountProxy.drive || accountProxy;
	    if (driveProxy.hash) {
	        accountRealtime.network?.disconnect();
	        throw new Error('Separate drive channels are not supported yet');
	    }
	    const signingKeys = {
	        edPrivate: accountProxy.edPrivate || allocated.edPrivate,
	        edPublic: accountProxy.edPublic || blockInfo?.edPublic || allocated.edPublic,
	    };
	    if (!signingKeys.edPrivate || !signingKeys.edPublic) {
	        accountRealtime.network?.disconnect();
	        throw new Error('Account signing keys are unavailable');
	    }
	    if (Hash.getSignPublicFromPrivate(signingKeys.edPrivate) !== signingKeys.edPublic) {
	        accountRealtime.network?.disconnect();
	        throw new Error('Account signing keys do not match');
	    }
	    const pinpad = await promiseCall(Pinpad.create, Pinpad, [accountRealtime.network, signingKeys])
	        .catch(err => {
	            accountRealtime.network?.disconnect();
	            throw err;
	        });
	    const userObject = UserObject.init(driveProxy, {
	        loggedIn: true,
	        outer: true,
	        edPublic: signingKeys.edPublic,
	    });
	    userObject.fixFiles();

	    let closed = false;
	    const assertOpen = () => {
	        if (closed) { throw new Error('SDK session is closed'); }
	    };
	    const syncDrive = () => new Promise(resolve => {
	        Realtime.whenRealtimeSyncs(accountRealtime.realtime, resolve);
	    });

	    return {
	        admin: createAdminApi(pinpad, origin, assertOpen),
	        getDriveTree() {
	            assertOpen();
	            return clone(driveProxy);
	        },
	        async createFolder(path, name) {
	            assertOpen();
	            const newPath = await createDriveFolder(userObject, path, name);
	            await syncDrive();
	            return newPath;
	        },
	        async moveItem(fromPath, destinationPath) {
	            assertOpen();
	            await moveDriveItem(userObject, fromPath, destinationPath);
	            await syncDrive();
	        },
	        async deleteFile(path) {
	            assertOpen();
	            await deleteDriveFile(userObject, path);
	            await syncDrive();
	        },
	        async downloadFile(path) {
	            assertOpen();
	            return downloadDriveFile(userObject, path, origin, fileHost);
	        },
	        async uploadFile(file, uploadOptions = {}) {
	            assertOpen();
	            const drivePath = resolveDriveFolderPath(userObject, uploadOptions.path);
	            if (!file || typeof file.arrayBuffer !== 'function') {
	                throw new Error('file must be a browser File or Blob');
	            }
	            const data = new Uint8Array(await file.arrayBuffer());
	            const metadata = {
	                name: uploadOptions.name || file.name || 'file',
	                type: file.type || 'application/octet-stream',
	                size: data.length,
	                owners: [signingKeys.edPublic],
	            };
	            const hash = Hash.createRandomHash('file');
	            const secret = Hash.getSecrets('file', hash);
	            const id = secret.channel;
	            const size = FileCrypto.computeEncryptedSize(data.length, metadata) +
	                (data.length ? 0 : 16);
	            const pending = await promiseCall(pinpad.uploadStatus, pinpad, [{id, size}]);
	            if (pending) {
	                const cancel = uploadOptions.onPending &&
	                    await uploadOptions.onPending({id, size});
	                if (!cancel) { throw new Error('An upload for this file is already pending'); }
	                await promiseCall(pinpad.uploadCancel, pinpad, [{id, size}]);
	            }

	            const keyPair = {
	                publicKey: Util.decodeBase64(signingKeys.edPublic),
	                secretKey: Util.decodeBase64(signingKeys.edPrivate),
	            };
	            const uploadAuth = await command(origin, keyPair, {command: 'UPLOAD_COOKIE', id});
	            let cookie = uploadAuth?.cookie;
	            if (!cookie) { throw new Error('The server did not issue an upload cookie'); }

	            const uploadOrigin = fileHost || origin;
	            const uploadUrl = new URL('/upload-blob/' + id.slice(0, 2) + '/' + id, uploadOrigin);
	            const nextChunk = FileCrypto.encrypt(data, metadata, secret.keys.cryptKey);
	            let sent = 0;
	            while (true) {
	                const chunk = await new Promise((resolve, reject) => {
	                    nextChunk((err, result) => {
	                        if (err) { return reject(new Error(err)); }
	                        resolve(result);
	                    });
	                });
	                if (!chunk) { break; }
	                const signature = Util.encodeBase64(
	                    nacl.sign(Util.decodeUTF8(cookie), keyPair.secretKey)
	                );
	                const response = await fetch(uploadUrl, {
	                    method: 'POST',
	                    headers: {'Content-Type': 'application/json'},
	                    body: JSON.stringify({
	                        chunk: Util.encodeBase64(chunk),
	                        sig: signature,
	                        edPublic: signingKeys.edPublic,
	                    }),
	                });
	                const body = await response.json();
	                if (!response.ok || !body || body.error) {
	                    throw new Error(body?.error || 'File upload failed (HTTP ' + response.status + ')');
	                }
	                if (typeof body.cookie !== 'string' || !body.cookie) {
	                    throw new Error('The server returned an invalid upload cookie');
	                }
	                cookie = body.cookie;
	                sent += chunk.length;
	                uploadOptions.onProgress?.(Math.min(100, sent / size * 100));
	            }

	            await promiseCall(pinpad.ownedUploadComplete, pinpad, [id]);
	            const href = '/file/#' + hash;
	            const entry = {
	                title: metadata.name,
	                href,
	                channel: id,
	                owners: metadata.owners,
	                fileType: metadata.type,
	            };
	            const entryId = await promiseCall(userObject.pushData, userObject, [entry]);
	            userObject.add(entryId, drivePath);
	            await syncDrive();
	            return {id: entryId, channel: id, href, metadata};
	        },
	        close() {
	            if (closed) { return; }
	            closed = true;
	            pinpad.destroy();
	            accountRealtime.network?.disconnect();
	        },
	    };
	};

	const createCryptPadSDK = (configuration = {}) => {
	    if (typeof configuration.serverUrl !== 'string') {
	        throw new Error('serverUrl is required');
	    }
	    const config = Object.assign({}, configuration);
	    return {
	        connect(credentials = {}) {
	            return connect(config, credentials, false);
	        },
	        connectWithSSO(credentials = {}) {
	            if (!credentials.seed) { throw new Error('An SSO seed is required'); }
	            return connect(config, {
	                username: credentials.seed,
	                password: credentials.password === undefined ? '' : credentials.password,
	                sessionToken: credentials.sessionToken,
	                loginSalt: credentials.loginSalt,
	            }, true);
	        },
	    };
	};

	exports.createCryptPadSDK = createCryptPadSDK;

	return exports;

})({});
