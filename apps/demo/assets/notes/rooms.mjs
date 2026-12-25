/*
The MIT License (MIT)

Copyright (c) 2018-present, Yuxi (Evan) You

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
*/
import { WebSocketClient as ie } from "./websocket-client.mjs";
// ../../node_modules/@vue/shared/dist/shared.esm-bundler.js
// @__NO_SIDE_EFFECTS__
function e(e) {
	let t = /* @__PURE__ */ Object.create(null);
	for (let n of e.split(",")) t[n] = 1;
	return (e) => e in t;
}
var E = {}, ti = [], i = () => {}, a = () => !1, o = (e) => e.charCodeAt(0) === 111 && e.charCodeAt(1) === 110 && (e.charCodeAt(2) > 122 || e.charCodeAt(2) < 97), s = (e) => e.startsWith("onUpdate:"), c = Object.assign, l = (e, t) => {
	let n = e.indexOf(t);
	n > -1 && e.splice(n, 1);
}, u = Object.prototype.hasOwnProperty, d = (e, t) => u.call(e, t), f = Array.isArray, p = (e) => S(e) === "[object Map]", m = (e) => S(e) === "[object Set]", h = (e) => S(e) === "[object Date]", g = (e) => typeof e == "function", _ = (e) => typeof e == "string", v = (e) => typeof e == "symbol", y = (e) => typeof e == "object" && !!e, b = (e) => (y(e) || g(e)) && g(e.then) && g(e.catch), x = Object.prototype.toString, S = (e) => x.call(e), ee = (e) => S(e).slice(8, -1), te = (e) => S(e) === "[object Object]", ne = (e) => _(e) && e !== "NaN" && e[0] !== "-" && "" + parseInt(e, 10) === e, re = /* @__PURE__ */ e(",key,ref,ref_for,ref_key,onVnodeBeforeMount,onVnodeMounted,onVnodeBeforeUpdate,onVnodeUpdated,onVnodeBeforeUnmount,onVnodeUnmounted"), t = (e) => {
	let t = /* @__PURE__ */ Object.create(null);
	return ((n) => t[n] || (t[n] = e(n)));
}, ae = /-\w/g, C = t((e) => e.replace(ae, (e) => e.slice(1).toUpperCase())), oe = /\B([A-Z])/g, se = t((e) => e.replace(oe, "-$1").toLowerCase()), ce = t((e) => e.charAt(0).toUpperCase() + e.slice(1)), le = t((e) => e ? `on${ce(e)}` : ""), w = (e, t) => !Object.is(e, t), T = (e, ...t) => {
	for (let n = 0; n < e.length; n++) e[n](...t);
}, ue = (e, t, n, r = !1) => {
	Object.defineProperty(e, t, {
		configurable: !0,
		enumerable: !1,
		writable: r,
		value: n
	});
}, de = (e) => {
	let t = parseFloat(e);
	return isNaN(t) ? e : t;
}, fe, pe = () => fe ||= typeof globalThis < "u" ? globalThis : typeof self < "u" ? self : typeof window < "u" ? window : typeof global < "u" ? global : {};
function me(e) {
	if (f(e)) {
		let t = {};
		for (let n = 0; n < e.length; n++) {
			let r = e[n], i = _(r) ? et(r) : me(r);
			if (i) for (let e in i) t[e] = i[e];
		}
		return t;
	}
	if (_(e) || y(e)) return e;
}
var he = /;(?![^(]*\))/g, ge = /:([^]+)/, _e = /"(?:[^"\\]|\\[^])*"|'(?:[^'\\]|\\[^])*'|\\[^]|\/\*[^]*?\*\//g;
function et(e) {
	let t = {};
	return e.replace(_e, (e) => e.startsWith("/*") ? "" : e).split(he).forEach((e) => {
		if (e) {
			let n = e.split(ge);
			n.length > 1 && (t[n[0].trim()] = n[1].trim());
		}
	}), t;
}
function tt(e) {
	let t = "";
	if (_(e)) t = e;
	else if (f(e)) for (let n = 0; n < e.length; n++) {
		let r = tt(e[n]);
		r && (t += r + " ");
	}
	else if (y(e)) for (let n in e) e[n] && (t += n + " ");
	return t.trim();
}
var n = "itemscope,allowfullscreen,formnovalidate,ismap,nomodule,novalidate,playsinline,readonly", nt = /* @__PURE__ */ e(n);
n + "";
function rt(e) {
	return !!e || e === "";
}
function D(e, t, n) {
	if (e.length !== t.length) return !1;
	let r = !0;
	for (let i = 0; r && i < e.length; i++) r = ot(e[i], t[i], n);
	return r;
}
function it(e, t, n) {
	let r = p(e), i = p(t);
	if (r || i || (r = m(e), i = m(t), r || i)) return r && i ? function(e, t, n) {
		if (e.size !== t.size) return !1;
		let r = Array.from(t), i = new Uint8Array(r.length);
		for (let t of e) {
			let e = -1;
			for (let a = 0; a < r.length; a++) if (!i[a] && ot(t, r[a], n)) {
				e = a;
				break;
			}
			if (e < 0) return !1;
			i[e] = 1;
		}
		return !0;
	}(e, t, n) : !1;
	if (Object.keys(e).length !== Object.keys(t).length) return !1;
	for (let r in e) {
		let i = e.hasOwnProperty(r), a = t.hasOwnProperty(r);
		if (i && !a || !i && a || !ot(e[r], t[r], n)) return !1;
	}
	return String(e) === String(t);
}
function at(e, t, n, r) {
	n ||= [/* @__PURE__ */ new Map(), /* @__PURE__ */ new Map()];
	let [i, a] = n;
	if (i.has(e) || a.has(t)) return i.get(e) === t && a.get(t) === e;
	i.set(e, t), a.set(t, e);
	let o = r(e, t, n);
	return i.delete(e), a.delete(t), o;
}
function ot(e, t, n) {
	if (e === t) return !0;
	let r = h(e), i = h(t);
	return r || i ? r && i ? e.getTime() === t.getTime() : !1 : (r = v(e), i = v(t), r || i ? e === t : (r = f(e), i = f(t), r || i ? r && i ? at(e, t, n, D) : !1 : (r = y(e), i = y(t), r || i ? !r || !i ? !1 : at(e, t, n, it) : String(e) === String(t))));
}
function st(e, t) {
	return e.findIndex((e) => ot(e, t));
}
var ct = (e) => !!(e && e.__v_isRef === !0), O = (e) => _(e) ? e : e == null ? "" : f(e) || y(e) && (e.toString === x || !g(e.toString)) ? ct(e) ? O(e.value) : JSON.stringify(e, lt, 2) : String(e), lt = (e, t) => ct(t) ? lt(e, t.value) : p(t) ? { [`Map(${t.size})`]: [...t.entries()].reduce((e, [t, n], r) => (e[ut(t, r) + " =>"] = n, e), {}) } : m(t) ? { [`Set(${t.size})`]: [...t.values()].map((e) => ut(e)) } : v(t) ? ut(t) : y(t) && !f(t) && !te(t) ? String(t) : t, ut = (e, t = "") => v(e) ? `Symbol(${e.description ?? t})` : e, 
// ../../node_modules/@vue/reactivity/dist/reactivity.esm-bundler.js
k, dt = class {
	constructor(e = !1) {
		this.detached = e, this._active = !0, this._on = 0, this.effects = [], this.cleanups = [], this._isPaused = !1, this._warnOnRun = !0, this.__v_skip = !0, !e && k && (k.active ? (this.parent = k, this.index = (k.scopes || (k.scopes = [])).push(this) - 1) : (this._active = !1, this._warnOnRun = !1));
	}
	get active() {
		return this._active;
	}
	pause() {
		if (this._active) {
			this._isPaused = !0;
			let e, t;
			if (this.scopes) {
				let n = this.scopes.slice();
				for (e = 0, t = n.length; e < t; e++) n[e].pause();
			}
			for (e = 0, t = this.effects.length; e < t; e++) this.effects[e].pause();
		}
	}
	resume() {
		if (this._active && this._isPaused) {
			this._isPaused = !1;
			let e, t;
			if (this.scopes) {
				let n = this.scopes.slice();
				for (e = 0, t = n.length; e < t; e++) n[e].resume();
			}
			let n = this.effects.slice();
			for (e = 0, t = n.length; e < t; e++) n[e].resume();
		}
	}
	run(e) {
		if (this._active) {
			let t = k;
			try {
				return k = this, e();
			} finally {
				k = t;
			}
		}
	}
	on() {
		++this._on === 1 && (this.prevScope = k, k = this);
	}
	off() {
		if (this._on > 0 && --this._on === 0) {
			if (k === this) k = this.prevScope;
			else {
				let e = k;
				for (; e;) {
					if (e.prevScope === this) {
						e.prevScope = this.prevScope;
						break;
					}
					e = e.prevScope;
				}
			}
			this.prevScope = void 0;
		}
	}
	stop(e) {
		if (this._active) {
			this._active = !1;
			let t, n;
			for (t = 0, n = this.effects.length; t < n; t++) this.effects[t].stop();
			for (this.effects.length = 0, t = 0, n = this.cleanups.length; t < n; t++) this.cleanups[t]();
			if (this.cleanups.length = 0, this.scopes) {
				let e = this.scopes.slice();
				for (t = 0, n = e.length; t < n; t++) e[t].stop(!0);
				this.scopes.length = 0;
			}
			if (!this.detached && this.parent && !e) {
				let e = this.parent.scopes.pop();
				e && e !== this && (this.parent.scopes[this.index] = e, e.index = this.index);
			}
			this.parent = void 0;
		}
	}
}, A, ft = /* @__PURE__ */ new WeakSet(), pt = class {
	constructor(e) {
		this.fn = e, this.deps = void 0, this.depsTail = void 0, this.flags = 5, this.next = void 0, this.cleanup = void 0, this.scheduler = void 0, k && (k.active ? k.effects.push(this) : this.flags &= -2);
	}
	pause() {
		this.flags |= 64;
	}
	resume() {
		this.flags & 64 && (this.flags &= -65, ft.has(this) && (ft.delete(this), this.trigger()));
	}
	notify() {
		this.flags & 2 && !(this.flags & 32) || this.flags & 8 || _t(this);
	}
	run() {
		if (!(this.flags & 1)) return this.fn();
		this.flags |= 2, fn(this), nn(this);
		let e = A, t = j;
		A = this, j = !0;
		try {
			return this.fn();
		} finally {
			rn(this), A = e, j = t, this.flags &= -3;
		}
	}
	stop() {
		if (this.flags & 1) {
			for (let e = this.deps; e; e = e.nextDep) sn(e);
			this.deps = this.depsTail = void 0, fn(this), this.onStop && this.onStop(), this.flags &= -2;
		}
	}
	trigger() {
		this.flags & 64 ? ft.add(this) : this.scheduler ? this.scheduler() : this.runIfDirty();
	}
	runIfDirty() {
		an(this) && this.run();
	}
	get dirty() {
		return an(this);
	}
}, mt = 0, ht, gt;
function _t(e, t = !1) {
	e.flags |= 8, t ? (e.next = gt, gt = e) : (e.next = ht, ht = e);
}
function en() {
	mt++;
}
function tn() {
	if (--mt > 0) return;
	if (gt) {
		let e = gt;
		for (gt = void 0; e;) {
			let t = e.next;
			e.next = void 0, e.flags &= -9, e = t;
		}
	}
	let e;
	for (; ht;) {
		let t = ht;
		for (ht = void 0; t;) {
			let n = t.next;
			if (t.next = void 0, t.flags &= -9, t.flags & 1) try {
				t.trigger();
			} catch (t) {
				e ||= t;
			}
			t = n;
		}
	}
	if (e) throw e;
}
function nn(e) {
	for (let t = e.deps; t; t = t.nextDep) t.version = -1, t.prevActiveLink = t.dep.activeLink, t.dep.activeLink = t;
}
function rn(e) {
	let t, n = e.depsTail, r = n;
	for (; r;) {
		let e = r.prevDep;
		r.version === -1 ? (r === n && (n = e), sn(r), cn(r)) : t = r, r.dep.activeLink = r.prevActiveLink, r.prevActiveLink = void 0, r = e;
	}
	e.deps = t, e.depsTail = n;
}
function an(e) {
	for (let t = e.deps; t; t = t.nextDep) if (t.dep.version !== t.version || t.dep.computed && (on(t.dep.computed) || t.dep.version !== t.version)) return !0;
	return !!e._dirty;
}
function on(e) {
	if (e.flags & 4 && !(e.flags & 16) || (e.flags &= -17, e.globalVersion === pn) || (e.globalVersion = pn, !e.isSSR && e.flags & 128 && (!e.deps && !e._dirty || !an(e)))) return;
	e.flags |= 2;
	let t = e.dep, n = A, r = j;
	A = e, j = !0;
	try {
		nn(e);
		let n = e.fn(e._value);
		(t.version === 0 || w(n, e._value)) && (e.flags |= 128, e._value = n, t.version++);
	} catch (e) {
		throw t.version++, e;
	} finally {
		A = n, j = r, rn(e), e.flags &= -3;
	}
}
function sn(e, t = !1) {
	let { dep: n, prevSub: r, nextSub: i } = e;
	if (r && (r.nextSub = i, e.prevSub = void 0), i && (i.prevSub = r, e.nextSub = void 0), n.subs === e && (n.subs = r, !r && n.computed)) {
		n.computed.flags &= -5;
		for (let e = n.computed.deps; e; e = e.nextDep) sn(e, !0);
	}
	!t && !--n.sc && n.map && n.map.delete(n.key);
}
function cn(e) {
	let { prevDep: t, nextDep: n } = e;
	t && (t.nextDep = n, e.prevDep = void 0), n && (n.prevDep = t, e.nextDep = void 0);
}
var j = !0, ln = [];
function un() {
	ln.push(j), j = !1;
}
function dn() {
	let e = ln.pop();
	j = e === void 0 || e;
}
function fn(e) {
	let { cleanup: t } = e;
	if (e.cleanup = void 0, t) {
		let e = A;
		A = void 0;
		try {
			t();
		} finally {
			A = e;
		}
	}
}
var pn = 0, mn = class {
	constructor(e, t) {
		this.sub = e, this.dep = t, this.version = t.version, this.nextDep = this.prevDep = this.nextSub = this.prevSub = this.prevActiveLink = void 0;
	}
}, hn = class {
	constructor(e) {
		this.computed = e, this.version = 0, this.activeLink = void 0, this.subs = void 0, this.map = void 0, this.key = void 0, this.sc = 0, this.__v_skip = !0;
	}
	track(e) {
		if (!A || !j || A === this.computed) return;
		let t = this.activeLink;
		if (t === void 0 || t.sub !== A) t = this.activeLink = new mn(A, this), A.deps ? (t.prevDep = A.depsTail, A.depsTail.nextDep = t, A.depsTail = t) : A.deps = A.depsTail = t, gn(t);
		else if (t.version === -1 && (t.version = this.version, t.nextDep)) {
			let e = t.nextDep;
			e.prevDep = t.prevDep, t.prevDep && (t.prevDep.nextDep = e), t.prevDep = A.depsTail, t.nextDep = void 0, A.depsTail.nextDep = t, A.depsTail = t, A.deps === t && (A.deps = e);
		}
		return t;
	}
	trigger(e) {
		this.version++, pn++, this.notify(e);
	}
	notify(e) {
		en();
		try {
			for (let e = this.subs; e; e = e.prevSub) e.sub.notify() && e.sub.dep.notify();
		} finally {
			tn();
		}
	}
};
function gn(e) {
	if (e.dep.sc++, e.sub.flags & 4) {
		let t = e.dep.computed;
		if (t && !e.dep.subs) {
			t.flags |= 20;
			for (let e = t.deps; e; e = e.nextDep) gn(e);
		}
		let n = e.dep.subs;
		n !== e && (e.prevSub = n, n && (n.nextSub = e)), e.dep.subs = e;
	}
}
var _n = /* @__PURE__ */ new WeakMap(), er = /* @__PURE__ */ Symbol(""), tr = /* @__PURE__ */ Symbol(""), nr = /* @__PURE__ */ Symbol("");
function M(e, t, n) {
	if (j && A) {
		let t = _n.get(e);
		t || _n.set(e, t = /* @__PURE__ */ new Map());
		let r = t.get(n);
		r || (t.set(n, r = new hn()), r.map = t, r.key = n), r.track();
	}
}
function rr(e, t, n, r, i, a) {
	let o = _n.get(e);
	if (!o) {
		pn++;
		return;
	}
	let s = (e) => {
		e && e.trigger();
	};
	if (en(), t === "clear") o.forEach(s);
	else {
		let i = f(e), a = i && ne(n);
		if (i && n === "length") {
			let e = Number(r);
			o.forEach((t, n) => {
				(n === "length" || n === nr || !v(n) && n >= e) && s(t);
			});
		} else switch ((n !== void 0 || o.has(void 0)) && s(o.get(n)), a && s(o.get(nr)), t) {
			case "add":
				i ? a && s(o.get("length")) : (s(o.get(er)), p(e) && s(o.get(tr)));
				break;
			case "delete":
				i || (s(o.get(er)), p(e) && s(o.get(tr)));
				break;
			case "set": p(e) && s(o.get(er));
		}
	}
	tn();
}
function ir(e) {
	let t = /* @__PURE__ */ F(e);
	return t === e || (M(t, "iterate", nr), /* @__PURE__ */ P(e)) ? t : /* @__PURE__ */ N(e) ? /* @__PURE__ */ na(e) ? t.map((e) => ia(I(e))) : t.map(ia) : t.map(I);
}
function ar(e) {
	return M(e = /* @__PURE__ */ F(e), "iterate", nr), e;
}
function or(e, t) {
	return /* @__PURE__ */ N(e) ? ia(/* @__PURE__ */ na(e) ? I(t) : t) : I(t);
}
var sr = {
	__proto__: null,
	[Symbol.iterator]() {
		return cr(this, Symbol.iterator, (e) => or(this, e));
	},
	concat(...e) {
		return ir(this).concat(...e.map((e) => f(e) ? ir(e) : e));
	},
	entries() {
		return cr(this, "entries", (e) => (e[1] = or(this, e[1]), e));
	},
	every(e, t) {
		return dr(this, "every", e, t, void 0, arguments);
	},
	filter(e, t) {
		return dr(this, "filter", e, t, (e) => e.map((e) => or(this, e)), arguments);
	},
	find(e, t) {
		return dr(this, "find", e, t, (e) => or(this, e), arguments);
	},
	findIndex(e, t) {
		return dr(this, "findIndex", e, t, void 0, arguments);
	},
	findLast(e, t) {
		return dr(this, "findLast", e, t, (e) => or(this, e), arguments);
	},
	findLastIndex(e, t) {
		return dr(this, "findLastIndex", e, t, void 0, arguments);
	},
	forEach(e, t) {
		return dr(this, "forEach", e, t, void 0, arguments);
	},
	includes(...e) {
		return pr(this, "includes", e);
	},
	indexOf(...e) {
		return pr(this, "indexOf", e);
	},
	join(e) {
		return ir(this).join(e);
	},
	lastIndexOf(...e) {
		return pr(this, "lastIndexOf", e);
	},
	map(e, t) {
		return dr(this, "map", e, t, void 0, arguments);
	},
	pop() {
		return mr(this, "pop");
	},
	push(...e) {
		return mr(this, "push", e);
	},
	reduce(e, ...t) {
		return fr(this, "reduce", e, t);
	},
	reduceRight(e, ...t) {
		return fr(this, "reduceRight", e, t);
	},
	shift() {
		return mr(this, "shift");
	},
	some(e, t) {
		return dr(this, "some", e, t, void 0, arguments);
	},
	splice(...e) {
		return mr(this, "splice", e);
	},
	toReversed() {
		return ir(this).toReversed();
	},
	toSorted(e) {
		return ir(this).toSorted(e);
	},
	toSpliced(...e) {
		return ir(this).toSpliced(...e);
	},
	unshift(...e) {
		return mr(this, "unshift", e);
	},
	values() {
		return cr(this, "values", (e) => or(this, e));
	}
};
function cr(e, t, n) {
	let r = ar(e), i = r[t], a = i.call(r);
	if (r !== e && !/* @__PURE__ */ P(e)) {
		if (a[Symbol.toStringTag] === "Array Iterator") {
			let e = Object.create(Object.getPrototypeOf(a));
			return e.next = () => lr(a.next(), n), i !== ur[t] && Object.defineProperties(e, {
				return: { get() {
					let e = a.return;
					return typeof e == "function" ? e.bind(a) : e;
				} },
				throw: { get() {
					let e = a.throw;
					return typeof e == "function" ? e.bind(a) : e;
				} }
			}), e;
		}
		a._next = a.next, a.next = () => lr(a._next(), n);
	}
	return a;
}
function lr(e, t) {
	return e.done || (e.value = t(e.value)), e;
}
var ur = Array.prototype;
function dr(e, t, n, r, i, a) {
	let o = ar(e), s = o !== e && !/* @__PURE__ */ P(e), c = o[t];
	if (c !== ur[t]) {
		let t = c.apply(e, a);
		return s ? I(t) : t;
	}
	let l = n;
	o !== e && (s ? l = function(t, r) {
		return n.call(this, or(e, t), r, e);
	} : n.length > 2 && (l = function(t, r) {
		return n.call(this, t, r, e);
	}));
	let u = c.call(o, l, r);
	return s && i ? i(u) : u;
}
function fr(e, t, n, r) {
	let i = ar(e), a = i !== e && !/* @__PURE__ */ P(e), o = n, s = !1;
	i !== e && (a ? (s = r.length === 0, o = function(t, r, i) {
		return s && (s = !1, t = or(e, t)), n.call(this, t, or(e, r), i, e);
	}) : n.length > 3 && (o = function(t, r, i) {
		return n.call(this, t, r, i, e);
	}));
	let c = i[t](o, ...r);
	return s ? or(e, c) : c;
}
function pr(e, t, n) {
	let r = /* @__PURE__ */ F(e);
	M(r, "iterate", nr);
	let i = r[t](...n);
	return (i === -1 || i === !1) && /* @__PURE__ */ ra(n[0]) ? (n[0] = /* @__PURE__ */ F(n[0]), r[t](...n)) : i;
}
function mr(e, t, n = []) {
	un(), en();
	let r = (/* @__PURE__ */ F(e))[t].apply(e, n);
	return tn(), dn(), r;
}
var hr = /* @__PURE__ */ e("__proto__,__v_isRef,__isVue"), gr = new Set(/* @__PURE__ */ Object.getOwnPropertyNames(Symbol).filter((e) => e !== "arguments" && e !== "caller").map((e) => Symbol[e]).filter(v));
function _r(e) {
	v(e) || (e = String(e));
	let t = /* @__PURE__ */ F(this);
	return M(t, "has", e), t.hasOwnProperty(e);
}
var ei = class {
	constructor(e = !1, t = !1) {
		this._isReadonly = e, this._isShallow = t;
	}
	get(e, t, n) {
		if (t === "__v_skip") return e.__v_skip;
		let r = this._isReadonly, i = this._isShallow;
		if (t === "__v_isReactive") return !r;
		if (t === "__v_isReadonly") return r;
		if (t === "__v_isShallow") return i;
		if (t === "__v_raw") return n === (r ? i ? gi : hi : i ? mi : pi).get(e) || Object.getPrototypeOf(e) === Object.getPrototypeOf(n) ? e : void 0;
		let a = f(e);
		if (!r) {
			let e;
			if (a && (e = sr[t])) return e;
			if (t === "hasOwnProperty") return _r;
		}
		let o = Reflect.get(e, t, /* @__PURE__ */ L(e) ? e : n);
		if ((v(t) ? gr.has(t) : hr(t)) || (r || M(e, "get", t), i)) return o;
		if (/* @__PURE__ */ L(o)) {
			let e = a && ne(t) ? o : o.value;
			return r && y(e) ? /* @__PURE__ */ ea(e) : e;
		}
		return y(o) ? r ? /* @__PURE__ */ ea(o) : /* @__PURE__ */ _i(o) : o;
	}
}, r = class extends ei {
	constructor(e = !1) {
		super(!1, e);
	}
	set(e, t, n, r) {
		let i = e[t], a = f(e) && ne(t);
		if (!this._isShallow) {
			let e = /* @__PURE__ */ N(i);
			if (!/* @__PURE__ */ P(n) && !/* @__PURE__ */ N(n) && (i = /* @__PURE__ */ F(i), n = /* @__PURE__ */ F(n)), !a && /* @__PURE__ */ L(i) && !/* @__PURE__ */ L(n)) return e || (i.value = n), !0;
		}
		let o = a ? Number(t) < e.length : d(e, t), s = Reflect.set(e, t, n, /* @__PURE__ */ L(e) ? e : r);
		return e === /* @__PURE__ */ F(r) && s && (o ? w(n, i) && rr(e, "set", t, n, i) : rr(e, "add", t, n)), s;
	}
	deleteProperty(e, t) {
		let n = d(e, t), r = e[t], i = Reflect.deleteProperty(e, t);
		return i && n && rr(e, "delete", t, void 0, r), i;
	}
	has(e, t) {
		let n = Reflect.has(e, t);
		return v(t) && gr.has(t) || M(e, "has", t), n;
	}
	ownKeys(e) {
		return M(e, "iterate", f(e) ? "length" : er), Reflect.ownKeys(e);
	}
}, ni = class extends ei {
	constructor(e = !1) {
		super(!0, e);
	}
	set(e, t) {
		return !0;
	}
	deleteProperty(e, t) {
		return !0;
	}
}, ri = /* @__PURE__ */ new r(), ii = /* @__PURE__ */ new ni(), ai = /* @__PURE__ */ new r(!0), oi = (e) => e, si = (e) => Reflect.getPrototypeOf(e);
function ci(e) {
	return function(...t) {
		return e === "delete" ? !1 : e === "clear" ? void 0 : this;
	};
}
function li(e, t) {
	let n = function(e, t) {
		let n = {
			get(n) {
				let r = this.__v_raw, i = /* @__PURE__ */ F(r), a = /* @__PURE__ */ F(n);
				e || (w(n, a) && M(i, "get", n), M(i, "get", a));
				let { has: o } = si(i), s = t ? oi : e ? ia : I;
				if (o.call(i, n)) return s(r.get(n));
				if (o.call(i, a)) return s(r.get(a));
				r !== i && r.get(n);
			},
			get size() {
				let t = this.__v_raw;
				return !e && M(/* @__PURE__ */ F(t), "iterate", er), t.size;
			},
			has(t) {
				let n = this.__v_raw, r = /* @__PURE__ */ F(n), i = /* @__PURE__ */ F(t);
				return e || (w(t, i) && M(r, "has", t), M(r, "has", i)), t === i ? n.has(t) : n.has(t) || n.has(i);
			},
			forEach(n, r) {
				let i = this, a = i.__v_raw, o = /* @__PURE__ */ F(a), s = t ? oi : e ? ia : I;
				return !e && M(o, "iterate", er), a.forEach((e, t) => n.call(r, s(e), s(t), i));
			}
		};
		return c(n, e ? {
			add: ci("add"),
			set: ci("set"),
			delete: ci("delete"),
			clear: ci("clear")
		} : {
			add(e) {
				let n = /* @__PURE__ */ F(this), r = si(n), i = /* @__PURE__ */ F(e), a = !t && !/* @__PURE__ */ P(e) && !/* @__PURE__ */ N(e) ? i : e;
				return r.has.call(n, a) || w(e, a) && r.has.call(n, e) || w(i, a) && r.has.call(n, i) || (n.add(a), rr(n, "add", a, a)), this;
			},
			set(e, n) {
				t || /* @__PURE__ */ P(n) || /* @__PURE__ */ N(n) || (n = /* @__PURE__ */ F(n));
				let r = /* @__PURE__ */ F(this), { has: i, get: a } = si(r), o = i.call(r, e);
				o ||= (e = /* @__PURE__ */ F(e), i.call(r, e));
				let s = a.call(r, e);
				return r.set(e, n), o ? w(n, s) && rr(r, "set", e, n, s) : rr(r, "add", e, n), this;
			},
			delete(e) {
				let t = /* @__PURE__ */ F(this), { has: n, get: r } = si(t), i = n.call(t, e);
				i ||= (e = /* @__PURE__ */ F(e), n.call(t, e));
				let a = r ? r.call(t, e) : void 0, o = t.delete(e);
				return i && rr(t, "delete", e, void 0, a), o;
			},
			clear() {
				let e = /* @__PURE__ */ F(this), t = e.size !== 0, n = e.clear();
				return t && rr(e, "clear", void 0, void 0, void 0), n;
			}
		}), [
			"keys",
			"values",
			"entries",
			Symbol.iterator
		].forEach((r) => {
			n[r] = function(e, t, n) {
				return function(...r) {
					let i = this.__v_raw, a = /* @__PURE__ */ F(i), o = p(a), s = e === "entries" || e === Symbol.iterator && o, l = e === "keys" && o, u = i[e](...r), d = n ? oi : t ? ia : I;
					return !t && M(a, "iterate", l ? tr : er), c(Object.create(u), { next() {
						let { value: e, done: t } = u.next();
						return t ? {
							value: e,
							done: t
						} : {
							value: s ? [d(e[0]), d(e[1])] : d(e),
							done: t
						};
					} });
				};
			}(r, e, t);
		}), n;
	}(e, t);
	return (r, i, a) => i === "__v_isReactive" ? !e : i === "__v_isReadonly" ? e : i === "__v_isShallow" ? t : i === "__v_raw" ? r : Reflect.get(d(n, i) && i in r ? n : r, i, a);
}
var ui = { get: /* @__PURE__ */ li(!1, !1) }, di = { get: /* @__PURE__ */ li(!1, !0) }, fi = { get: /* @__PURE__ */ li(!0, !1) }, pi = /* @__PURE__ */ new WeakMap(), mi = /* @__PURE__ */ new WeakMap(), hi = /* @__PURE__ */ new WeakMap(), gi = /* @__PURE__ */ new WeakMap();
// @__NO_SIDE_EFFECTS__
function _i(e) {
	return /* @__PURE__ */ N(e) ? e : ta(e, !1, ri, ui, pi);
}
// @__NO_SIDE_EFFECTS__
function ea(e) {
	return ta(e, !0, ii, fi, hi);
}
function ta(e, t, n, r, i) {
	if (!y(e) || e.__v_raw && !(t && e.__v_isReactive) || e.__v_skip || !Object.isExtensible(e)) return e;
	let a = i.get(e);
	if (a) return a;
	let o = function(e) {
		switch (e) {
			case "Object":
			case "Array": return 1;
			case "Map":
			case "Set":
			case "WeakMap":
			case "WeakSet": return 2;
			default: return 0;
		}
	}(ee(e));
	if (o === 0) return e;
	let s = new Proxy(e, o === 2 ? r : n);
	return i.set(e, s), s;
}
// @__NO_SIDE_EFFECTS__
function na(e) {
	return /* @__PURE__ */ N(e) ? /* @__PURE__ */ na(e.__v_raw) : !!(e && e.__v_isReactive);
}
// @__NO_SIDE_EFFECTS__
function N(e) {
	return !!(e && e.__v_isReadonly);
}
// @__NO_SIDE_EFFECTS__
function P(e) {
	return !!(e && e.__v_isShallow);
}
// @__NO_SIDE_EFFECTS__
function ra(e) {
	return e ? !!e.__v_raw : !1;
}
// @__NO_SIDE_EFFECTS__
function F(e) {
	let t = e && e.__v_raw;
	return t ? /* @__PURE__ */ F(t) : e;
}
var I = (e) => y(e) ? /* @__PURE__ */ _i(e) : e, ia = (e) => y(e) ? /* @__PURE__ */ ea(e) : e;
// @__NO_SIDE_EFFECTS__
function L(e) {
	return e ? e.__v_isRef === !0 : !1;
}
// @__NO_SIDE_EFFECTS__
function R(e) {
	return /* @__PURE__ */ L(e) ? e : new aa(e, !1);
}
var aa = class {
	constructor(e, t) {
		this.dep = new hn(), this.__v_isRef = !0, this.__v_isShallow = !1, this._rawValue = t ? e : /* @__PURE__ */ F(e), this._value = t ? e : I(e), this.__v_isShallow = t;
	}
	get value() {
		return this.dep.track(), this._value;
	}
	set value(e) {
		let t = this._rawValue, n = this.__v_isShallow || /* @__PURE__ */ P(e) || /* @__PURE__ */ N(e);
		e = n ? e : /* @__PURE__ */ F(e), w(e, t) && (this._rawValue = e, this._value = n ? e : I(e), this.dep.trigger());
	}
};
function oa(e) {
	return /* @__PURE__ */ L(e) ? e.value : e;
}
var sa = {
	get: (e, t, n) => t === "__v_raw" ? e : oa(Reflect.get(e, t, n)),
	set: (e, t, n, r) => {
		let i = e[t];
		return /* @__PURE__ */ L(i) && !/* @__PURE__ */ L(n) ? (i.value = n, !0) : Reflect.set(e, t, n, r);
	}
};
function ca(e) {
	return /* @__PURE__ */ na(e) ? e : new Proxy(e, sa);
}
var la = class {
	constructor(e, t, n) {
		this.fn = e, this.setter = t, this._value = void 0, this.dep = new hn(this), this.__v_isRef = !0, this.deps = void 0, this.depsTail = void 0, this.flags = 16, this.globalVersion = pn - 1, this.next = void 0, this.effect = this, this.__v_isReadonly = !t, this.isSSR = n;
	}
	notify() {
		if (this.flags |= 16, !(this.flags & 8) && A !== this) return _t(this, !0), !0;
	}
	get value() {
		let e = this.dep.track();
		return on(this), e && (e.version = this.dep.version), this._value;
	}
	set value(e) {
		this.setter && this.setter(e);
	}
};
// @__NO_SIDE_EFFECTS__
function ua(e, t, n = !1) {
	let r, i;
	return g(e) ? r = e : (r = e.get, i = e.set), new la(r, i, n);
}
var da = {}, fa = /* @__PURE__ */ new WeakMap(), pa = void 0;
function ma(e, t = !1, n = pa) {
	if (n) {
		let t = fa.get(n);
		t || fa.set(n, t = []), t.push(e);
	}
}
function ha(e, t, n = E) {
	let { immediate: r, deep: a, once: o, scheduler: s, augmentJob: c, call: u } = n, d = (e) => a ? e : /* @__PURE__ */ P(e) || a === !1 || a === 0 ? ga(e, 1) : ga(e), p, m, h, _, v = !1, y = !1;
	if (/* @__PURE__ */ L(e) ? (m = () => e.value, v = /* @__PURE__ */ P(e)) : /* @__PURE__ */ na(e) ? (m = () => d(e), v = !0) : f(e) ? (y = !0, v = e.some((e) => /* @__PURE__ */ na(e) || /* @__PURE__ */ P(e)), m = () => e.map((e) => {
		if (/* @__PURE__ */ L(e)) return e.value;
		if (/* @__PURE__ */ na(e)) return d(e);
		if (g(e)) return u ? u(e, 2) : e();
	})) : m = g(e) ? t ? u ? () => u(e, 2) : e : () => {
		if (h) {
			un();
			try {
				h();
			} finally {
				dn();
			}
		}
		let t = pa;
		pa = p;
		try {
			return u ? u(e, 3, [_]) : e(_);
		} finally {
			pa = t;
		}
	} : i, t && a) {
		let e = m, t = a === !0 ? 1e400 : a;
		m = () => ga(e(), t);
	}
	let b = k, x = () => {
		p.stop(), b && b.active && l(b.effects, p);
	};
	if (o && t) {
		let e = t;
		t = (...t) => {
			try {
				return e(...t);
			} finally {
				x();
			}
		};
	}
	let S = y ? Array(e.length).fill(da) : da, ee = (e) => {
		if (p.flags & 1 && (p.dirty || e)) {
			if (t) {
				let n = p.run();
				if (e || a || v || (y ? n.some((e, t) => w(e, S[t])) : w(n, S))) {
					let e = pa;
					un();
					try {
						h && h(), pa = p;
						let e = [
							n,
							S === da ? void 0 : y && S[0] === da ? [] : S,
							_
						];
						S = n, u ? u(t, 3, e) : t(...e);
					} finally {
						pa = e, dn();
					}
				}
			} else p.run();
		}
	};
	return c && c(ee), p = new pt(m), p.scheduler = s ? () => s(ee, !1) : ee, _ = (e) => ma(e, !1, p), h = p.onStop = () => {
		let e = fa.get(p);
		if (e) {
			if (u) u(e, 4);
			else for (let t of e) t();
			fa.delete(p);
		}
	}, t ? r ? ee(!0) : S = p.run() : s ? s(ee.bind(null, !0), !0) : p.run(), x.pause = p.pause.bind(p), x.resume = p.resume.bind(p), x.stop = x, x;
}
function ga(e, t = 1e400, n) {
	if (t <= 0 || !y(e) || e.__v_skip || ((n ||= /* @__PURE__ */ new Map()).get(e) || 0) >= t) return e;
	if (n.set(e, t), t--, /* @__PURE__ */ L(e)) ga(e.value, t, n);
	else if (f(e)) for (let r = 0; r < e.length; r++) ga(e[r], t, n);
	else if (m(e) || p(e)) e.forEach((e) => {
		ga(e, t, n);
	});
	else if (te(e)) {
		for (let r in e) ga(e[r], t, n);
		for (let r of Object.getOwnPropertySymbols(e)) Object.prototype.propertyIsEnumerable.call(e, r) && ga(e[r], t, n);
	}
	return e;
}
// ../../node_modules/@vue/runtime-core/dist/runtime-core.esm-bundler.js
function _a(e, t, n, r) {
	try {
		return r ? e(...r) : e();
	} catch (e) {
		eo(e, t, n);
	}
}
function z(e, t, n, r) {
	if (g(e)) {
		let i = _a(e, t, n, r);
		return i && b(i) && i.catch((e) => {
			eo(e, t, n);
		}), i;
	}
	if (f(e)) {
		let i = [];
		for (let a = 0; a < e.length; a++) i.push(z(e[a], t, n, r));
		return i;
	}
}
function eo(e, t, n, r = !0) {
	let i = t ? t.vnode : null, { errorHandler: a, throwUnhandledErrorInProduction: o } = t && t.appContext.config || E;
	if (t) {
		let r = t.parent, i = t.proxy, o = `https://vuejs.org/error-reference/#runtime-${n}`;
		for (; r;) {
			let t = r.ec;
			if (t) {
				for (let n = 0; n < t.length; n++) if (t[n](e, i, o) === !1) return;
			}
			r = r.parent;
		}
		if (a) {
			un(), _a(a, null, 10, [
				e,
				i,
				o
			]), dn();
			return;
		}
	}
	to(e, n, i, r, o);
}
function to(e, t, n, r = !0, i = !1) {
	if (i) throw e;
	console.error(e);
}
var B = [], V = -1, H = [], no = null, ro = 0, io = /* @__PURE__ */ Promise.resolve(), ao = null;
function oo(e) {
	let t = ao || io;
	return e ? t.then(this ? e.bind(this) : e) : t;
}
function so(e) {
	if (!(e.flags & 1)) {
		let t = po(e), n = B[B.length - 1];
		!n || !(e.flags & 2) && t >= po(n) ? B.push(e) : B.splice(function(e) {
			let t = V + 1, n = B.length;
			for (; t < n;) {
				let r = t + n >>> 1, i = B[r], a = po(i);
				a < e || a === e && i.flags & 2 ? t = r + 1 : n = r;
			}
			return t;
		}(t), 0, e), e.flags |= 1, co();
	}
}
function co() {
	ao ||= io.then(mo);
}
function lo(e, t, n, r = V + 1) {
	for (; r < B.length; r++) {
		let n = B[r];
		if (n && n.flags & 2) {
			if (e && n.id !== e.uid || t !== void 0 && !(n.id >= t)) continue;
			B.splice(r, 1), r = e ? r - 1 : V, n.flags & 4 && (n.flags &= -2), n(), n.flags & 4 || (n.flags &= -2);
		}
	}
}
function uo(e, t, n = 0) {
	if (H.length) {
		let e = H, r = 0;
		if (t) {
			e = [];
			for (let i = 0; i < H.length; i++) {
				let a = H[i];
				(a.i === void 0 ? t.has(a) : !a.i || a.i.uid < n) ? H[r++] = a : e.push(a);
			}
		}
		let i = [...new Set(e)].sort((e, t) => po(e) - po(t));
		if (H.length = r, no) {
			for (let e = 0; e < i.length; e++) no.push(i[e]);
			return;
		}
		for (no = i, ro = 0; ro < no.length; ro++) {
			let e = no[ro];
			e.flags & 4 && (e.flags &= -2), e.flags & 8 || e(), e.flags &= -2;
		}
		no = null, ro = 0;
	}
}
var fo = !1, po = (e) => e.id == null ? e.flags & 2 ? -1 : 1e400 : e.id;
function mo(e) {
	try {
		for (V = 0; V < B.length; V++) {
			let e = B[V];
			e && !(e.flags & 8) && (e.flags & 4 && (e.flags &= -2), _a(e, e.i, e.i ? 15 : 14), e.flags & 4 || (e.flags &= -2));
		}
	} finally {
		for (; V < B.length; V++) {
			let e = B[V];
			e && (e.flags &= -2);
		}
		V = -1, B.length = 0, uo(e), ao = null, (B.length || H.length) && mo(e);
	}
}
var U = null, ho = null;
function go(e) {
	let t = U;
	return U = e, ho = e && e.type.__scopeId || null, t;
}
function _o(e, t = U, n) {
	if (!t || e._n) return e;
	let r = (...n) => {
		r._d && ff(-1);
		let i = go(t), a = lf.length, o;
		try {
			o = e(...n);
		} finally {
			for (let e = lf.length; e > a; e--) uf();
			go(i), r._d && ff(1);
		}
		return o;
	};
	return r._n = !0, r._c = !0, r._d = !0, r;
}
function es(e, t) {
	if (U === null) return e;
	let n = rm(U), r = e.dirs ||= [];
	for (let e = 0; e < t.length; e++) {
		let [i, a, o, s = E] = t[e];
		i && (g(i) && (i = {
			mounted: i,
			updated: i
		}), i.deep && ga(a), r.push({
			dir: i,
			instance: n,
			value: a,
			oldValue: void 0,
			arg: o,
			modifiers: s
		}));
	}
	return e;
}
function ts(e, t, n, r) {
	let i = e.dirs, a = t && t.dirs;
	for (let o = 0; o < i.length; o++) {
		let s = i[o];
		a && (s.oldValue = a[o].value);
		let c = s.dir[r];
		c && (un(), z(c, n, 8, [
			e.el,
			s,
			e,
			t
		]), dn());
	}
}
function ns(e, t, n = !1) {
	let r = up();
	if (r || au) {
		let i = au ? au._context.provides : r ? r.parent == null || r.ce ? r.vnode.appContext && r.vnode.appContext.provides : r.parent.provides : void 0;
		if (i && e in i) return i[e];
		if (arguments.length > 1) return n && g(t) ? t.call(r && r.proxy) : t;
	}
}
var rs = /* @__PURE__ */ Symbol.for("v-scx"), is = () => ns(rs);
function as(e, t, n) {
	return os(e, t, n);
}
function os(e, t, n = E) {
	let { immediate: r, deep: a, flush: o, once: s } = n, l = c({}, n), u = t && r || !t && o !== "post", d;
	if (gp) {
		if (o === "sync") {
			let e = is();
			d = e.__watcherHandles ||= [];
		} else if (!u) {
			let e = () => {};
			return e.stop = i, e.resume = i, e.pause = i, e;
		}
	}
	let f = $;
	l.call = (e, t, n) => z(e, f, t, n);
	let p = !1;
	o === "post" ? l.scheduler = (e) => {
		e.i = f, G(e, f && f.suspense);
	} : o !== "sync" && (p = !0, l.scheduler = (e, t) => {
		t ? e() : so(e);
	}), l.augmentJob = (e) => {
		t && (e.flags |= 4), p && (e.flags |= 2, f && (e.id = f.uid, e.i = f));
	};
	let m = ha(e, t, l);
	return gp && (d ? d.push(m) : u && m()), m;
}
function ss(e, t, n) {
	let r = this.proxy, i = _(e) ? e.includes(".") ? cs(r, e) : () => r[e] : e.bind(r, r), a;
	g(t) ? a = t : (a = t.handler, n = t);
	let o = pp(this), s = os(i, a.bind(r), n);
	return o(), s;
}
function cs(e, t) {
	let n = t.split(".");
	return () => {
		let t = e;
		for (let e = 0; e < n.length && t; e++) t = t[n[e]];
		return t;
	};
}
var ls = /* @__PURE__ */ Symbol("_vte"), us = (e) => e.__isTeleport, ds = /* @__PURE__ */ Symbol("_leaveCb");
function fs(e) {
	if (!rc(e)) return us(e.type) && e.children ? function(e) {
		let t = e[0];
		if (e.length > 1) {
			for (let n of e) if (n.type !== q) {
				t = n;
				break;
			}
		}
		return t;
	}(e.children) : e;
	if (e.component) return e.component.subTree;
	let { shapeFlag: t, children: n } = e;
	if (n) {
		if (t & 16) return n[0];
		if (t & 32 && g(n.default)) return n.default();
	}
}
function ps(e, t) {
	if (e.shapeFlag & 6 && e.component) {
		e.transition = t;
		let n = e.component.subTree;
		ps(us(n.type) && fs(n) || n, t);
	} else if (e.shapeFlag & 128) e.ssContent.transition = t.clone(e.ssContent), e.ssFallback.transition = t.clone(e.ssFallback);
	else if (e.transition = t, e.type === K && f(e.children)) {
		let n = fu(e.children, !1);
		n && ps(n, t);
	}
}
function ms(e) {
	if (e.component) return ms(e.component.subTree);
	if (e.type === K) {
		let t = f(e.children) && fu(e.children, !1);
		return t ? ms(t) : void 0;
	}
	if (e.type !== q) return e;
}
function hs(e) {
	e.ids = [
		e.ids[0] + e.ids[2]++ + "-",
		0,
		0
	];
}
function gs(e, t) {
	let n;
	return !!((n = Object.getOwnPropertyDescriptor(e, t)) && !n.configurable);
}
var _s = /* @__PURE__ */ new WeakMap();
function ec(e, t, n, r, i = !1) {
	if (f(e)) {
		e.forEach((e, a) => ec(e, t && (f(t) ? t[a] : t), n, r, i));
		return;
	}
	if (nc(r) && !i) {
		r.shapeFlag & 512 && r.type.__asyncResolved && r.component.subTree.component && ec(e, t, n, r.component.subTree);
		return;
	}
	let o = r.shapeFlag & 4 ? rm(r.component) : r.el, s = i ? null : o, { i: c, r: u } = e, p = t && t.r, m = c.refs === E ? c.refs = {} : c.refs, h = c.setupState, v = /* @__PURE__ */ F(h), y = h === E ? a : (e) => !gs(m, e) && d(v, e), b = (e, t) => !(t && gs(m, t));
	if (p != null && p !== u && (tc(t), _(p) ? (m[p] = null, y(p) && (h[p] = null)) : /* @__PURE__ */ L(p) && (b(p, t.k) && (p.value = null), t.k && (m[t.k] = null))), g(u)) _a(u, c, 12, [s, m]);
	else {
		let t = _(u), r = /* @__PURE__ */ L(u);
		if (t || r) {
			let a = () => {
				if (e.f) {
					let n = t ? y(u) ? h[u] : m[u] : b(u) || !e.k ? u.value : m[e.k];
					if (i) f(n) && l(n, o);
					else if (f(n)) n.includes(o) || n.push(o);
					else if (t) m[u] = [o], y(u) && (h[u] = m[u]);
					else {
						let t = [o];
						b(u, e.k) && (u.value = t), e.k && (m[e.k] = t);
					}
				} else t ? (m[u] = s, y(u) && (h[u] = s)) : r && (b(u, e.k) && (u.value = s), e.k && (m[e.k] = s));
			};
			if (s) {
				let t = () => {
					a(), _s.delete(e);
				};
				t.id = -1, _s.set(e, t), G(t, n);
			} else tc(e), a();
		}
	}
}
function tc(e) {
	let t = _s.get(e);
	t && (t.flags |= 8, _s.delete(e));
}
pe().requestIdleCallback, pe().cancelIdleCallback;
var nc = (e) => !!e.type.__asyncLoader, rc = (e) => e.type.__isKeepAlive;
function ic(e, t) {
	oc(e, "a", t);
}
function ac(e, t) {
	oc(e, "da", t);
}
function oc(e, t, n = $) {
	let r = e.__wdc ||= () => {
		let t = n;
		for (; t;) {
			if (t.isDeactivated) return;
			t = t.parent;
		}
		return e();
	};
	if (cc(t, r, n), n) {
		let e = n.parent;
		for (; e && e.parent;) rc(e.parent.vnode) && sc(r, t, n, e), e = e.parent;
	}
}
function sc(e, t, n, r) {
	let i = cc(t, e, r, !0);
	hc(() => {
		l(r[t], i);
	}, n);
}
function cc(e, t, n = $, r = !1) {
	if (n) {
		let i = n[e] || (n[e] = []), a = t.__weh ||= (...r) => {
			un();
			let i = pp(n), a = z(t, n, e, r);
			return i(), dn(), a;
		};
		return r ? i.unshift(a) : i.push(a), a;
	}
}
var lc = (e) => (t, n = $) => {
	gp && e !== "sp" || cc(e, (...e) => t(...e), n);
}, uc = lc("bm"), dc = lc("m"), fc = lc("bu"), pc = lc("u"), mc = lc("bum"), hc = lc("um"), gc = lc("sp"), _c = lc("rtg"), el = lc("rtc");
function tl(e, t = $) {
	cc("ec", e, t);
}
var nl = /* @__PURE__ */ Symbol.for("v-ndc");
function rl(e, t, n, r) {
	let i, a = n && n[r], o = f(e);
	if (o || _(e)) {
		let n = o && /* @__PURE__ */ na(e), r = !1, s = !1;
		n && (r = !/* @__PURE__ */ P(e), s = /* @__PURE__ */ N(e), e = ar(e)), i = Array(e.length);
		for (let n = 0, o = e.length; n < o; n++) i[n] = t(r ? s ? ia(I(e[n])) : I(e[n]) : e[n], n, void 0, a && a[n]);
	} else if (typeof e == "number") {
		if (!Number.isInteger(e) || e < 0) i = [];
		else {
			i = Array(e);
			for (let n = 0; n < e; n++) i[n] = t(n + 1, n, void 0, a && a[n]);
		}
	} else if (y(e)) {
		if (e[Symbol.iterator]) i = Array.from(e, (e, n) => t(e, n, void 0, a && a[n]));
		else {
			let n = Object.keys(e);
			i = Array(n.length);
			for (let r = 0, o = n.length; r < o; r++) {
				let o = n[r];
				i[r] = t(e[o], o, r, a && a[r]);
			}
		}
	} else i = [];
	return n && (n[r] = i), i;
}
var il = (e) => e ? hp(e) ? rm(e) : il(e.parent) : null, al = /* @__PURE__ */ c(/* @__PURE__ */ Object.create(null), {
	$: (e) => e,
	$el: (e) => e.vnode.el,
	$data: (e) => e.data,
	$props: (e) => e.props,
	$attrs: (e) => e.attrs,
	$slots: (e) => e.slots,
	$refs: (e) => e.refs,
	$parent: (e) => il(e.parent),
	$root: (e) => il(e.root),
	$host: (e) => e.ce,
	$emit: (e) => e.emit,
	$options: (e) => ml(e),
	$forceUpdate: (e) => e.f ||= () => {
		so(e.update);
	},
	$nextTick: (e) => e.n ||= oo.bind(e.proxy),
	$watch: (e) => ss.bind(e)
}), ol = (e, t) => e !== E && !e.__isScriptSetup && d(e, t), sl = {
	get({ _: e }, t) {
		if (t === "__v_skip") return !0;
		let { ctx: n, setupState: r, data: i, props: a, accessCache: o, type: s, appContext: c } = e;
		if (t[0] !== "$") {
			let e = o[t];
			if (e !== void 0) switch (e) {
				case 1: return r[t];
				case 2: return i[t];
				case 4: return n[t];
				case 3: return a[t];
			}
			else if (ol(r, t)) return o[t] = 1, r[t];
			else if (i !== E && d(i, t)) return o[t] = 2, i[t];
			else if (d(a, t)) return o[t] = 3, a[t];
			else if (n !== E && d(n, t)) return o[t] = 4, n[t];
			else ll && (o[t] = 0);
		}
		let l = al[t], u, f;
		if (l) return t === "$attrs" && M(e.attrs, "get", ""), l(e);
		if ((u = s.__cssModules) && (u = u[t])) return u;
		if (n !== E && d(n, t)) return o[t] = 4, n[t];
		if (f = c.config.globalProperties, d(f, t)) return f[t];
	},
	set({ _: e }, t, n) {
		let { data: r, setupState: i, ctx: a } = e;
		return ol(i, t) ? (i[t] = n, !0) : r !== E && d(r, t) ? (r[t] = n, !0) : d(e.props, t) || t[0] === "$" && t.slice(1) in e ? !1 : (a[t] = n, !0);
	},
	has({ _: { data: e, setupState: t, accessCache: n, ctx: r, appContext: i, props: a, type: o } }, s) {
		let c;
		return !!(n[s] || e !== E && s[0] !== "$" && d(e, s) || ol(t, s) || d(a, s) || d(r, s) || d(al, s) || d(i.config.globalProperties, s) || (c = o.__cssModules) && c[s]);
	},
	defineProperty(e, t, n) {
		return n.get == null ? d(n, "value") && this.set(e, t, n.value, null) : e._.accessCache[t] = 0, Reflect.defineProperty(e, t, n);
	}
};
function cl(e) {
	return f(e) ? e.reduce((e, t) => (e[t] = null, e), {}) : e;
}
var ll = !0;
function ul(e) {
	let t = ml(e), n = e.proxy, r = e.ctx;
	ll = !1, t.beforeCreate && fl(t.beforeCreate, e, "bc");
	let { data: a, computed: o, methods: s, watch: c, provide: l, inject: u, created: d, beforeMount: p, mounted: m, beforeUpdate: h, updated: _, activated: v, deactivated: b, beforeDestroy: x, beforeUnmount: S, destroyed: ee, unmounted: te, render: ne, renderTracked: re, renderTriggered: ie, errorCaptured: ae, serverPrefetch: C, expose: oe, inheritAttrs: se, components: ce, directives: le, filters: w } = t;
	if (u && dl(u, r, null), s) for (let e in s) {
		let t = s[e];
		g(t) && (r[e] = t.bind(n));
	}
	if (a) {
		let t = a.call(n, n);
		y(t) && (e.data = /* @__PURE__ */ _i(t));
	}
	if (ll = !0, o) for (let e in o) {
		let t = o[e], a = im({
			get: g(t) ? t.bind(n, n) : g(t.get) ? t.get.bind(n, n) : i,
			set: !g(t) && g(t.set) ? t.set.bind(n) : i
		});
		Object.defineProperty(r, e, {
			enumerable: !0,
			configurable: !0,
			get: () => a.value,
			set: (e) => a.value = e
		});
	}
	if (c) for (let e in c) pl(c[e], r, n, e);
	if (l) {
		let e = g(l) ? l.call(n) : l;
		Reflect.ownKeys(e).forEach((t) => {
			{
				let n = e[t];
				if ($) {
					let e = $.provides, r = $.parent && $.parent.provides;
					r === e && (e = $.provides = Object.create(r)), e[t] = n;
				}
			}
		});
	}
	function T(e, t) {
		f(t) ? t.forEach((t) => e(t.bind(n))) : t && e(t.bind(n));
	}
	if (d && fl(d, e, "c"), T(uc, p), T(dc, m), T(fc, h), T(pc, _), T(ic, v), T(ac, b), T(tl, ae), T(el, re), T(_c, ie), T(mc, S), T(hc, te), T(gc, C), f(oe)) {
		if (oe.length) {
			let t = e.exposed ||= {};
			oe.forEach((e) => {
				Object.defineProperty(t, e, {
					get: () => n[e],
					set: (t) => n[e] = t,
					enumerable: !0
				});
			});
		} else e.exposed ||= {};
	}
	ne && e.render === i && (e.render = ne), se != null && (e.inheritAttrs = se), ce && (e.components = ce), le && (e.directives = le), C && hs(e);
}
function dl(e, t, n = i) {
	f(e) && (e = eu(e));
	for (let n in e) {
		let r = e[n], i;
		i = y(r) ? "default" in r ? ns(r.from || n, r.default, !0) : ns(r.from || n) : ns(r), /* @__PURE__ */ L(i) ? Object.defineProperty(t, n, {
			enumerable: !0,
			configurable: !0,
			get: () => i.value,
			set: (e) => i.value = e
		}) : t[n] = i;
	}
}
function fl(e, t, n) {
	z(f(e) ? e.map((e) => e.bind(t.proxy)) : e.bind(t.proxy), t, n);
}
function pl(e, t, n, r) {
	let i = r.includes(".") ? cs(n, r) : () => n[r];
	if (_(e)) {
		let n = t[e];
		g(n) && as(i, n);
	} else if (g(e)) as(i, e.bind(n));
	else if (y(e)) {
		if (f(e)) e.forEach((e) => pl(e, t, n, r));
		else {
			let r = g(e.handler) ? e.handler.bind(n) : t[e.handler];
			g(r) && as(i, r, e);
		}
	}
}
function ml(e) {
	let t = e.type, { mixins: n, extends: r } = t, { mixins: i, optionsCache: a, config: { optionMergeStrategies: o } } = e.appContext, s = a.get(t), c;
	return s ? c = s : !i.length && !n && !r ? c = t : (c = {}, i.length && i.forEach((e) => hl(c, e, o, !0)), hl(c, t, o)), y(t) && a.set(t, c), c;
}
function hl(e, t, n, r = !1) {
	let { mixins: i, extends: a } = t;
	a && hl(e, a, n, !0), i && i.forEach((t) => hl(e, t, n, !0));
	for (let i in t) if (!(r && i === "expose")) {
		let r = gl[i] || n && n[i];
		e[i] = r ? r(e[i], t[i]) : t[i];
	}
	return e;
}
var gl = {
	data: _l,
	props: nu,
	emits: nu,
	methods: tu,
	computed: tu,
	beforeCreate: W,
	created: W,
	beforeMount: W,
	mounted: W,
	beforeUpdate: W,
	updated: W,
	beforeDestroy: W,
	beforeUnmount: W,
	destroyed: W,
	unmounted: W,
	activated: W,
	deactivated: W,
	errorCaptured: W,
	serverPrefetch: W,
	components: tu,
	directives: tu,
	watch: function(e, t) {
		if (!e) return t;
		if (!t) return e;
		let n = c(/* @__PURE__ */ Object.create(null), e);
		for (let r in t) n[r] = W(e[r], t[r]);
		return n;
	},
	provide: _l,
	inject: function(e, t) {
		return tu(eu(e), eu(t));
	}
};
function _l(e, t) {
	return t ? e ? function() {
		return c(g(e) ? e.call(this, this) : e, g(t) ? t.call(this, this) : t);
	} : t : e;
}
function eu(e) {
	if (f(e)) {
		let t = {};
		for (let n = 0; n < e.length; n++) t[e[n]] = e[n];
		return t;
	}
	return e;
}
function W(e, t) {
	return e ? [...new Set([].concat(e, t))] : t;
}
function tu(e, t) {
	return e ? c(/* @__PURE__ */ Object.create(null), e, t) : t;
}
function nu(e, t) {
	return e ? f(e) && f(t) ? [.../* @__PURE__ */ new Set([...e, ...t])] : c(/* @__PURE__ */ Object.create(null), cl(e), cl(t ?? {})) : t;
}
function ru() {
	return {
		app: null,
		config: {
			isNativeTag: a,
			performance: !1,
			globalProperties: {},
			optionMergeStrategies: {},
			errorHandler: void 0,
			warnHandler: void 0,
			compilerOptions: {}
		},
		mixins: [],
		components: {},
		directives: {},
		provides: /* @__PURE__ */ Object.create(null),
		optionsCache: /* @__PURE__ */ new WeakMap(),
		propsCache: /* @__PURE__ */ new WeakMap(),
		emitsCache: /* @__PURE__ */ new WeakMap()
	};
}
var iu = 0, au = null, ou = (e, t) => t === "modelValue" || t === "model-value" ? e.modelModifiers : e[`${t}Modifiers`] || e[`${C(t)}Modifiers`] || e[`${se(t)}Modifiers`];
function su(e, t, ...n) {
	if (e.isUnmounted) return;
	let r = e.vnode.props || E, i = n, a = t.startsWith("update:"), o = a && ou(r, t.slice(7));
	o && (o.trim && (i = n.map((e) => _(e) ? e.trim() : e)), o.number && (i = i.map(de)));
	let s, c = r[s = le(t)] || r[s = le(C(t))];
	!c && a && (c = r[s = le(se(t))]), c && z(c, e, 6, i);
	let l = r[s + "Once"];
	if (l) {
		if (!e.emitted) e.emitted = {};
		else if (e.emitted[s]) return;
		e.emitted[s] = !0, z(l, e, 6, i);
	}
}
var cu = /* @__PURE__ */ new WeakMap();
function lu(e, t, n = !1) {
	let r = n ? cu : t.emitsCache, i = r.get(e);
	if (i !== void 0) return i;
	let a = e.emits, o = {}, s = !1;
	if (!g(e)) {
		let r = (e) => {
			let n = lu(e, t, !0);
			n && (s = !0, c(o, n));
		};
		!n && t.mixins.length && t.mixins.forEach(r), e.extends && r(e.extends), e.mixins && e.mixins.forEach(r);
	}
	return !a && !s ? (y(e) && r.set(e, null), null) : (f(a) ? a.forEach((e) => o[e] = null) : c(o, a), y(e) && r.set(e, o), o);
}
function uu(e, t) {
	return !e || !o(t) ? !1 : (t = t.slice(2), t = t === "Once" ? t : t.replace(/Once$/, ""), d(e, t[0].toLowerCase() + t.slice(1)) || d(e, se(t)) || d(e, t));
}
function du(e) {
	let { type: t, vnode: n, proxy: r, withProxy: i, propsOptions: [a], slots: o, attrs: c, emit: l, render: u, renderCache: d, props: f, data: p, setupState: m, ctx: h, inheritAttrs: g } = e, _ = go(e), v, y;
	try {
		if (n.shapeFlag & 4) {
			let e = i || r;
			v = ip(u.call(e, e, d, f, m, p, h)), y = c;
		} else {
			let e = t;
			v = ip(e.length > 1 ? e(f, {
				attrs: c,
				slots: o,
				emit: l
			}) : e(f, null)), y = t.props ? c : pu(c);
		}
	} catch (t) {
		lf.length = 0, eo(t, e, 1), v = ep(q);
	}
	let b = v;
	if (y && g !== !1) {
		let e = Object.keys(y), { shapeFlag: t } = b;
		e.length && t & 7 && (a && e.some(s) && (y = mu(y, a)), b = tp(b, y, !1, !0));
	}
	return n.dirs && (b = tp(b, null, !1, !0), b.dirs = b.dirs ? b.dirs.concat(n.dirs) : n.dirs), n.transition && ps(us(b.type) && fs(b) || b, n.transition), v = b, go(_), v;
}
function fu(e, t = !0) {
	let n;
	for (let t = 0; t < e.length; t++) {
		let r = e[t];
		if (mf(r)) {
			if (r.type !== q || r.children === "v-if") {
				if (n) return;
				n = r;
			}
		} else return;
	}
	return n;
}
var pu = (e) => {
	let t;
	for (let n in e) (n === "class" || n === "style" || o(n)) && ((t ||= {})[n] = e[n]);
	return t;
}, mu = (e, t) => {
	let n = {};
	for (let r in e) s(r) && r.slice(9) in t || (n[r] = e[r]);
	return n;
};
function hu(e, t, n) {
	let r = Object.keys(t);
	if (r.length !== Object.keys(e).length) return !0;
	for (let i = 0; i < r.length; i++) {
		let a = r[i];
		if (!d(e, a) || gu(t, e, a) && !uu(n, a)) return !0;
	}
	return !1;
}
function gu(e, t, n) {
	let r = e[n], i = t[n];
	return n === "style" && y(r) && y(i) ? !ot(r, i) : r !== i;
}
function _u({ vnode: e, parent: t, suspense: n }, r) {
	for (; t;) {
		let n = t.subTree;
		if (n.suspense && n.suspense.activeBranch === e && (n.suspense.vnode.el = n.el = r, e = n), n === e) (e = t.vnode).el = r, t = t.parent;
		else break;
	}
	n && n.activeBranch === e && (n.vnode.el = r);
}
var ed = {}, td = () => Object.create(ed), nd = (e) => Object.getPrototypeOf(e) === ed;
function rd(e, t, n, r = !1) {
	let i = {}, a = td();
	e.propsDefaults = /* @__PURE__ */ Object.create(null), id(e, t, i, a);
	for (let t in e.propsOptions[0]) t in i || (i[t] = void 0);
	e.props = n ? r ? i : /* @__PURE__ */ function(e) {
		return ta(e, !1, ai, di, mi);
	}(i) : e.type.props ? i : a, e.attrs = a;
}
function id(e, t, n, r) {
	let [i, a] = e.propsOptions, o = !1, s;
	if (t) for (let c in t) {
		if (re(c)) continue;
		let l = t[c], u;
		i && d(i, u = C(c)) ? !a || !a.includes(u) ? n[u] = l : (s ||= {})[u] = l : uu(e.emitsOptions, c) || c in r && l === r[c] || (r[c] = l, o = !0);
	}
	if (a) {
		let t = /* @__PURE__ */ F(n), r = s || E;
		for (let o = 0; o < a.length; o++) {
			let s = a[o];
			n[s] = ad(i, t, s, r[s], e, !d(r, s));
		}
	}
	return o;
}
function ad(e, t, n, r, i, a) {
	let o = e[n];
	if (o != null) {
		let e = d(o, "default");
		if (e && r === void 0) {
			let e = o.default;
			if (o.type !== Function && !o.skipFactory && g(e)) {
				let { propsDefaults: a } = i;
				if (n in a) r = a[n];
				else {
					let o = pp(i);
					r = a[n] = e.call(null, t), o();
				}
			} else r = e;
			i.ce && i.ce._setProp(n, r);
		}
		o[0] && (a && !e ? r = !1 : o[1] && (r === "" || r === se(n)) && (r = !0));
	}
	return r;
}
var od = /* @__PURE__ */ new WeakMap();
function sd(e, t, n = !1) {
	let r = n ? od : t.propsCache, i = r.get(e);
	if (i) return i;
	let a = e.props, o = {}, s = [], l = !1;
	if (!g(e)) {
		let r = (e) => {
			l = !0;
			let [n, r] = sd(e, t, !0);
			c(o, n), r && s.push(...r);
		};
		!n && t.mixins.length && t.mixins.forEach(r), e.extends && r(e.extends), e.mixins && e.mixins.forEach(r);
	}
	if (!a && !l) return y(e) && r.set(e, ti), ti;
	if (f(a)) for (let e = 0; e < a.length; e++) {
		let t = C(a[e]);
		cd(t) && (o[t] = E);
	}
	else if (a) for (let e in a) {
		let t = C(e);
		if (cd(t)) {
			let n = a[e], r = o[t] = f(n) || g(n) ? { type: n } : c({}, n), i = r.type, l = !1, u = !0;
			if (f(i)) for (let e = 0; e < i.length; ++e) {
				let t = i[e], n = g(t) && t.name;
				if (n === "Boolean") {
					l = !0;
					break;
				}
				n === "String" && (u = !1);
			}
			else l = g(i) && i.name === "Boolean";
			r[0] = l, r[1] = u, (l || d(r, "default")) && s.push(t);
		}
	}
	let u = [o, s];
	return y(e) && r.set(e, u), u;
}
function cd(e) {
	return e[0] !== "$" && !re(e);
}
var ld = (e) => e === "_" || e === "_ctx" || e === "$stable", ud = (e) => f(e) ? e.map(ip) : [ip(e)], dd = (e, t, n) => {
	if (t._n) return t;
	let r = _o((...e) => ud(t(...e)), n);
	return r._c = !1, r;
}, fd = (e, t, n) => {
	let r = e._ctx;
	for (let n in e) {
		if (ld(n)) continue;
		let i = e[n];
		if (g(i)) t[n] = dd(n, i, r);
		else if (i != null) {
			let e = ud(i);
			t[n] = () => e;
		}
	}
}, pd = (e, t) => {
	let n = ud(t);
	e.slots.default = () => n;
}, md = (e, t, n) => {
	for (let r in t) (n || !ld(r)) && (e[r] = t[r]);
}, hd = (e, t, n) => {
	let r = e.slots = td();
	if (e.vnode.shapeFlag & 32) {
		let e = t._;
		e ? (md(r, t, n), n && ue(r, "_", e, !0)) : fd(t, r);
	} else t && pd(e, t);
}, gd = (e, t, n) => {
	let { vnode: r, slots: i } = e, a = !0, o = E;
	if (r.shapeFlag & 32) {
		let e = t._;
		e ? n && e === 1 ? a = !1 : md(i, t, n) : (a = !t.$stable, fd(t, i)), o = t;
	} else t && (pd(e, t), o = { default: 1 });
	if (a) for (let e in i) !ld(e) && o[e] == null && delete i[e];
}, G = function(e, t) {
	t && t.pendingBranch ? f(e) ? t.effects.push(...e) : t.effects.push(e) : function(e) {
		if (!f(e)) no && e.id === -1 ? no.splice(ro + 1, 0, e) : e.flags & 1 || (H.push(e), e.flags |= 1);
		else for (let t = 0; t < e.length; t++) H.push(e[t]);
		co();
	}(e);
};
function _d({ type: e, props: t }, n) {
	return n === "svg" && e === "foreignObject" || n === "mathml" && e === "annotation-xml" && t && t.encoding && t.encoding.includes("html") ? void 0 : n;
}
function ef({ effect: e, job: t }, n) {
	n ? (e.flags |= 32, t.flags |= 4) : (e.flags &= -33, t.flags &= -5);
}
function tf(e, t, n = !1) {
	let r = e.children, i = t.children;
	if (f(r) && f(i)) for (let e = 0; e < r.length; e++) {
		let t = r[e], a = i[e];
		a.shapeFlag & 1 && !a.dynamicChildren && ((a.patchFlag <= 0 || a.patchFlag === 32) && (a = i[e] = ap(i[e]), a.el = t.el), !n && a.patchFlag !== -2 && tf(t, a)), a.type === sf && (a.patchFlag === -1 && (a = i[e] = ap(a)), a.el = t.el), a.type === q && !a.el && (a.el = t.el);
	}
}
function nf(e) {
	let t = e.subTree.component;
	if (t) return t.asyncDep && !t.asyncResolved ? t : nf(t);
}
function rf(e) {
	if (e) for (let t = 0; t < e.length; t++) e[t].flags |= 8;
}
function af(e) {
	if (e.placeholder) return e.placeholder;
	let t = e.component;
	return t ? af(t.subTree) : null;
}
var of = (e) => e.__isSuspense, K = /* @__PURE__ */ Symbol.for("v-fgt"), sf = /* @__PURE__ */ Symbol.for("v-txt"), q = /* @__PURE__ */ Symbol.for("v-cmt"), cf = /* @__PURE__ */ Symbol.for("v-stc"), lf = [], J = null;
function Y(e = !1) {
	lf.push(J = e ? null : []);
}
function uf() {
	lf.pop(), J = lf[lf.length - 1] || null;
}
var df = 1;
function ff(e, t = !1) {
	df += e, e < 0 && J && t && (J.hasOnce = !0);
}
function pf(e) {
	return e.dynamicChildren = df > 0 ? J || ti : null, uf(), df > 0 && J && J.push(e), e;
}
function X(e, t, n, r, i, a) {
	return pf(Z(e, t, n, r, i, a, !0));
}
function mf(e) {
	return e ? e.__v_isVNode === !0 : !1;
}
function hf(e, t) {
	return e.type === t.type && e.key === t.key;
}
var gf = ({ key: e }) => e ?? null, _f = ({ ref: e, ref_key: t, ref_for: n }) => (typeof e == "number" && (e = "" + e), e == null ? null : _(e) || /* @__PURE__ */ L(e) || g(e) ? {
	i: U,
	r: e,
	k: t,
	f: !!n
} : e);
function Z(e, t = null, n = null, r = 0, i = null, a = e === K ? 0 : 1, o = !1, s = !1) {
	let c = {
		__v_isVNode: !0,
		__v_skip: !0,
		type: e,
		props: t,
		key: t && gf(t),
		ref: t && _f(t),
		scopeId: ho,
		slotScopeIds: null,
		children: n,
		component: null,
		suspense: null,
		ssContent: null,
		ssFallback: null,
		dirs: null,
		transition: null,
		el: null,
		anchor: null,
		target: null,
		targetStart: null,
		targetAnchor: null,
		staticCount: 0,
		shapeFlag: a,
		patchFlag: r,
		dynamicProps: i,
		dynamicChildren: null,
		appContext: null,
		ctx: U
	};
	return s ? (op(c, n), a & 128 && e.normalize(c)) : n && (c.shapeFlag |= _(n) ? 8 : 16), df > 0 && !o && J && (c.patchFlag > 0 || a & 6) && c.patchFlag !== 32 && J.push(c), c;
}
var ep = function(e, t = null, n = null, r = 0, i = null, a = !1) {
	var o;
	if (e && e !== nl || (e = q), mf(e)) {
		let r = tp(e, t, !0);
		return n && op(r, n), df > 0 && !a && J && (r.shapeFlag & 6 ? J[J.indexOf(e)] = r : J.push(r)), r.patchFlag = -2, r;
	}
	if (o = e, g(o) && "__vccOpts" in o && (e = e.__vccOpts), t) {
		t = function(e) {
			return e ? /* @__PURE__ */ ra(e) || nd(e) ? c({}, e) : e : null;
		}(t);
		let { class: e, style: n } = t;
		e && !_(e) && (t.class = tt(e)), y(n) && (/* @__PURE__ */ ra(n) && !f(n) && (n = c({}, n)), t.style = me(n));
	}
	let s = _(e) ? 1 : of(e) ? 128 : us(e) ? 64 : y(e) ? 4 : g(e) ? 2 : 0;
	return Z(e, t, n, r, i, s, a, !0);
};
function tp(e, t, n = !1, r = !1) {
	let { props: i, ref: a, patchFlag: o, children: s, transition: c } = e, l = t ? sp(i || {}, t) : i, u = {
		__v_isVNode: !0,
		__v_skip: !0,
		type: e.type,
		props: l,
		key: l && gf(l),
		ref: t && t.ref ? n && a ? f(a) ? a.concat(_f(t)) : [a, _f(t)] : _f(t) : a,
		scopeId: e.scopeId,
		slotScopeIds: e.slotScopeIds,
		children: s,
		target: e.target,
		targetStart: e.targetStart,
		targetAnchor: e.targetAnchor,
		staticCount: e.staticCount,
		shapeFlag: e.shapeFlag,
		patchFlag: t && e.type !== K ? o === -1 ? 16 : o | 16 : o,
		dynamicProps: e.dynamicProps,
		dynamicChildren: e.dynamicChildren,
		appContext: e.appContext,
		dirs: e.dirs,
		transition: c,
		component: e.component,
		suspense: e.suspense,
		ssContent: e.ssContent && tp(e.ssContent),
		ssFallback: e.ssFallback && tp(e.ssFallback),
		placeholder: e.placeholder,
		el: e.el,
		anchor: e.anchor,
		ctx: e.ctx,
		ce: e.ce,
		cacheIndex: e.cacheIndex
	};
	return c && r && ps(u, c.clone(u)), u;
}
function np(e = " ", t = 0) {
	return ep(sf, null, e, t);
}
function rp(e = "", t = !1) {
	return t ? (Y(), function(e, t, n, r, i) {
		return pf(ep(e, t, n, r, i, !0));
	}(q, null, e)) : ep(q, null, e);
}
function ip(e) {
	return e == null || typeof e == "boolean" ? ep(q) : f(e) ? ep(K, null, e.slice()) : mf(e) ? ap(e) : ep(sf, null, String(e));
}
function ap(e) {
	return e.el === null && e.patchFlag !== -1 || e.memo ? e : tp(e);
}
function op(e, t) {
	let n = 0, { shapeFlag: r } = e;
	if (t == null) t = null;
	else if (f(t)) n = 16;
	else if (typeof t == "object") {
		if (r & 65) {
			let n = t.default;
			n && (n._c && (n._d = !1), op(e, n()), n._c && (n._d = !0));
			return;
		}
		{
			n = 32;
			let r = t._;
			!r && !nd(t) ? t._ctx = U : r === 3 && U && (U.slots._ === 1 ? t._ = 1 : (t._ = 2, e.patchFlag |= 1024));
		}
	} else if (g(t)) {
		if (r & 65) {
			op(e, { default: t });
			return;
		}
		t = {
			default: t,
			_ctx: U
		}, n = 32;
	} else t = String(t), r & 64 ? (n = 16, t = [np(t)]) : n = 8;
	e.children = t, e.shapeFlag |= n;
}
function sp(...e) {
	let t = {};
	for (let n = 0; n < e.length; n++) {
		let r = e[n];
		for (let e in r) if (e === "class") t.class !== r.class && (t.class = tt([t.class, r.class]));
		else if (e === "style") t.style = me([t.style, r.style]);
		else if (o(e)) {
			let n = t[e], i = r[e];
			i && n !== i && !(f(n) && n.includes(i)) ? t[e] = n ? [].concat(n, i) : i : i == null && n == null && !s(e) && (t[e] = i);
		} else e !== "" && (t[e] = r[e]);
	}
	return t;
}
function Q(e, t, n, r = null) {
	z(e, t, 7, [n, r]);
}
var cp = ru(), lp = 0, $ = null, up = () => $ || U, dp, fp;
{
	let e = pe(), t = (t, n) => {
		let r;
		return (r = e[t]) || (r = e[t] = []), r.push(n), (e) => {
			r.length > 1 ? r.forEach((t) => t(e)) : r[0](e);
		};
	};
	dp = t("__VUE_INSTANCE_SETTERS__", (e) => $ = e), fp = t("__VUE_SSR_SETTERS__", (e) => gp = e);
}
var pp = (e) => {
	let t = $;
	return dp(e), e.scope.on(), () => {
		e.scope.off(), dp(t);
	};
}, mp = () => {
	$ && $.scope.off(), dp(null);
};
function hp(e) {
	return e.vnode.shapeFlag & 4;
}
var gp = !1;
function _p(e, t = !1, n = !1) {
	t && fp(t);
	let { props: r, children: i } = e.vnode, a = hp(e);
	rd(e, r, a, t), hd(e, i, n || t);
	let o = a ? function(e, t) {
		let n = e.type;
		e.accessCache = /* @__PURE__ */ Object.create(null), e.proxy = new Proxy(e.ctx, sl);
		let { setup: r } = n;
		if (r) {
			un();
			let n = e.setupContext = r.length > 1 ? function(e) {
				return {
					attrs: new Proxy(e.attrs, nm),
					slots: e.slots,
					emit: e.emit,
					expose: (t) => {
						e.exposed = t || {};
					}
				};
			}(e) : null, i = pp(e), a = _a(r, e, 0, [e.props, n]), o = b(a);
			if (dn(), i(), (o || e.sp) && !nc(e) && hs(e), o) {
				if (a.then(mp, mp), t) return a.then((n) => {
					fp(!0);
					try {
						em(e, n, t);
					} finally {
						fp(!1);
					}
				}).catch((t) => {
					eo(t, e, 0);
				});
				e.asyncDep = a;
			} else em(e, a, t);
		} else tm(e, t);
	}(e, t) : void 0;
	return t && fp(!1), o;
}
function em(e, t, n) {
	g(t) ? e.type.__ssrInlineRender ? e.ssrRender = t : e.render = t : y(t) && (e.setupState = ca(t)), tm(e, n);
}
function tm(e, t, n) {
	let r = e.type;
	e.render ||= r.render || i;
	{
		let t = pp(e);
		un();
		try {
			ul(e);
		} finally {
			dn(), t();
		}
	}
}
var nm = { get(e, t) {
	return M(e, "get", ""), e[t];
} };
function rm(e) {
	var t;
	return e.exposed ? e.exposeProxy ||= new Proxy(ca((t = e.exposed, !d(t, "__v_skip") && Object.isExtensible(t) && ue(t, "__v_skip", !0), t)), {
		get(t, n) {
			if (n in t) return t[n];
			if (n in al) return al[n](e);
		},
		has(e, t) {
			return t in e || t in al;
		}
	}) : e.proxy;
}
var im = (e, t) => /* @__PURE__ */ ua(e, t, gp), am = "3.5.44", 
// ../../node_modules/@vue/runtime-dom/dist/runtime-dom.esm-bundler.js
om = void 0, sm = typeof window < "u" && window.trustedTypes;
if (sm) try {
	om = /* @__PURE__ */ sm.createPolicy("vue", { createHTML: (e) => e });
} catch {}
var cm = om ? (e) => om.createHTML(e) : (e) => e, lm = "http://www.w3.org/2000/svg", um = "http://www.w3.org/1998/Math/MathML", dm = typeof document < "u" ? document : null, fm = dm && /* @__PURE__ */ dm.createElement("template"), pm = {
	insert: (e, t, n) => {
		t.insertBefore(e, n || null);
	},
	remove: (e) => {
		let t = e.parentNode;
		t && t.removeChild(e);
	},
	createElement: (e, t, n, r) => {
		let i = t === "svg" ? dm.createElementNS(lm, e) : t === "mathml" ? dm.createElementNS(um, e) : n ? dm.createElement(e, { is: n }) : dm.createElement(e);
		return e === "select" && r && r.multiple != null && i.setAttribute("multiple", r.multiple), i;
	},
	createText: (e) => dm.createTextNode(e),
	createComment: (e) => dm.createComment(e),
	setText: (e, t) => {
		e.nodeValue = t;
	},
	setElementText: (e, t) => {
		e.textContent = t;
	},
	parentNode: (e) => e.parentNode,
	nextSibling: (e) => e.nextSibling,
	querySelector: (e) => dm.querySelector(e),
	setScopeId(e, t) {
		e.setAttribute(t, "");
	},
	insertStaticContent(e, t, n, r, i, a) {
		let o = n ? n.previousSibling : t.lastChild;
		if (i && (i === a || i.nextSibling)) for (; t.insertBefore(i.cloneNode(!0), n), i !== a && (i = i.nextSibling););
		else {
			fm.innerHTML = cm(r === "svg" ? `<svg>${e}</svg>` : r === "mathml" ? `<math>${e}</math>` : e);
			let i = fm.content;
			if (r === "svg" || r === "mathml") {
				let e = i.firstChild;
				for (; e.firstChild;) i.appendChild(e.firstChild);
				i.removeChild(e);
			}
			t.insertBefore(i, n);
		}
		return [o ? o.nextSibling : t.firstChild, n ? n.previousSibling : t.lastChild];
	}
}, mm = /* @__PURE__ */ Symbol("_vtc"), hm = /* @__PURE__ */ Symbol("_vod"), gm = /* @__PURE__ */ Symbol("_vsh"), _m = /* @__PURE__ */ Symbol(""), eh = /(?:^|;)\s*display\s*:/, th = /\s*!important$/;
function nh(e, t, n) {
	if (f(n)) n.forEach((n) => nh(e, t, n));
	else if (n ??= "", t.startsWith("--")) th.test(n) ? e.setProperty(t, n.replace(th, ""), "important") : e.setProperty(t, n);
	else {
		let r = function(e, t) {
			let n = ih[t];
			if (n) return n;
			let r = C(t);
			if (r !== "filter" && r in e) return ih[t] = r;
			r = ce(r);
			for (let n = 0; n < rh.length; n++) {
				let i = rh[n] + r;
				if (i in e) return ih[t] = i;
			}
			return t;
		}(e, t);
		th.test(n) ? e.setProperty(se(r), n.replace(th, ""), "important") : e[r] = n;
	}
}
var rh = [
	"Webkit",
	"Moz",
	"ms"
], ih = {};
function ah(e, t, n, r) {
	return e.tagName === "TEXTAREA" && (t === "width" || t === "height") && _(r) && n === r;
}
var oh = "http://www.w3.org/1999/xlink";
function sh(e, t, n, r, i, a = nt(t)) {
	r && t.startsWith("xlink:") ? n == null ? e.removeAttributeNS(oh, t.slice(6, t.length)) : e.setAttributeNS(oh, t, n) : n == null || a && !rt(n) ? e.removeAttribute(t) : e.setAttribute(t, a ? "" : v(n) ? String(n) : n);
}
function ch(e, t, n, r, i) {
	if (t === "innerHTML" || t === "textContent") {
		n != null && (e[t] = t === "innerHTML" ? cm(n) : n);
		return;
	}
	let a = e.tagName;
	if (t === "value" && a !== "PROGRESS" && !a.includes("-")) {
		let r = a === "OPTION" ? e.getAttribute("value") || "" : e.value, i = n == null ? e.type === "checkbox" ? "on" : "" : String(n);
		r === i && "_value" in e || (e.value = i), n ?? e.removeAttribute(t), e._value = n;
		return;
	}
	let o = !1;
	if (n === "" || n == null) {
		let r = typeof e[t];
		r === "boolean" ? n = rt(n) : n == null && r === "string" ? (n = "", o = !0) : r === "number" && (n = 0, o = !0);
	}
	try {
		e[t] = n;
	} catch {}
	o && e.removeAttribute(i || t);
}
function lh(e, t, n, r) {
	e.addEventListener(t, n, r);
}
var uh = /* @__PURE__ */ Symbol("_vei");
function dh(e, t, n, r, i = null) {
	let a = e[uh] || (e[uh] = {}), o = a[t];
	if (r && o) o.value = r;
	else {
		let [n, s] = function(e) {
			let t, n;
			for (; (n = e.match(fh)) && !ph.test(e);) t ||= {}, e = e.slice(0, e.length - n[1].length), t[n[1].toLowerCase()] = !0;
			return [e[2] === ":" ? e.slice(3) : se(e.slice(2)), t];
		}(t);
		r ? lh(e, n, a[t] = function(e, t) {
			let n = (e) => {
				if (!e._vts) e._vts = Date.now();
				else if (e._vts <= n.attached) return;
				let r = n.value;
				if (f(r)) {
					let n = e.stopImmediatePropagation;
					e.stopImmediatePropagation = () => {
						n.call(e), e._stopped = !0;
					};
					let i = r.slice(), a = [e];
					for (let n = 0; n < i.length && !e._stopped; n++) {
						let e = i[n];
						e && z(e, t, 5, a);
					}
				} else z(r, t, 5, [e]);
			};
			return n.value = e, n.attached = gh(), n;
		}(r, i), s) : o && (function(e, t, n, r) {
			e.removeEventListener(t, n, r);
		}(e, n, o, s), a[t] = void 0);
	}
}
var fh = /(Once|Passive|Capture)$/, ph = /^on:?(?:Once|Passive|Capture)$/, mh = 0, hh = /* @__PURE__ */ Promise.resolve(), gh = () => mh ||= (hh.then(() => mh = 0), Date.now()), _h = (e) => e.charCodeAt(0) === 111 && e.charCodeAt(1) === 110 && e.charCodeAt(2) > 96 && e.charCodeAt(2) < 123, eg = (e, t, n, r, i, a) => {
	let c = i === "svg";
	t === "class" ? function(e, t, n) {
		let r = e[mm];
		r && (t = (t ? [t, ...r] : [...r]).join(" ")), t == null ? e.removeAttribute("class") : n ? e.setAttribute("class", t) : e.className = t;
	}(e, r, c) : t === "style" ? function(e, t, n) {
		let r = e.style, i = _(n), a = !1;
		if (n && !i) {
			if (t) {
				if (_(t)) for (let e of t.split(";")) {
					let t = e.slice(0, e.indexOf(":")).trim();
					n[t] ?? nh(r, t, "");
				}
				else for (let e in t) n[e] ?? nh(r, e, "");
			}
			for (let i in n) {
				i === "display" && (a = !0);
				let o = n[i];
				o == null ? nh(r, i, "") : ah(e, i, !_(t) && t ? t[i] : void 0, o) || nh(r, i, o);
			}
		} else if (i) {
			if (t !== n) {
				let e = r[_m];
				e && (n += ";" + e), r.cssText = n, a = eh.test(n);
			}
		} else t && e.removeAttribute("style");
		hm in e && (i && t === n || (e[hm] = a ? r.display : ""), e[gm] && (r.display = "none"));
	}(e, n, r) : o(t) ? s(t) || dh(e, t, n, r, a) : (t[0] === "." ? (t = t.slice(1), 1) : t[0] === "^" ? (t = t.slice(1), 0) : function(e, t, n, r) {
		if (r) return !!(t === "innerHTML" || t === "textContent" || t in e && _h(t) && g(n));
		if (t === "spellcheck" || t === "draggable" || t === "translate" || t === "autocorrect" || t === "sandbox" && e.tagName === "IFRAME" || t === "form" || t === "list" && e.tagName === "INPUT" || t === "type" && e.tagName === "TEXTAREA") return !1;
		if (t === "width" || t === "height") {
			let t = e.tagName;
			if (t === "IMG" || t === "VIDEO" || t === "CANVAS" || t === "SOURCE") return !1;
		}
		return _h(t) && _(n) ? !1 : t in e;
	}(e, t, r, c)) ? (ch(e, t, r), e.tagName.includes("-") || t !== "value" && t !== "checked" && t !== "selected" || sh(e, t, r, c, a, t !== "value")) : e._isVueCE && (function(e, t) {
		let n = e._def.props;
		if (!n) return !1;
		let r = C(t);
		return Array.isArray(n) ? n.some((e) => C(e) === r) : Object.keys(n).some((e) => C(e) === r);
	}(e, t) || e._def.__asyncLoader && (/[A-Z]/.test(t) || !_(r))) ? ch(e, C(t), r, a, t) : (t === "true-value" ? e._trueValue = r : t === "false-value" && (e._falseValue = r), sh(e, t, r, c));
}, tg = (e) => {
	let t = e.props["onUpdate:modelValue"] || !1;
	return f(t) ? (e) => T(t, e) : t;
};
function ng(e) {
	e.target.composing = !0;
}
function rg(e) {
	let t = e.target;
	t.composing && (t.composing = !1, t.dispatchEvent(new Event("input")));
}
var ig = /* @__PURE__ */ Symbol("_assign"), ag = /* @__PURE__ */ Symbol("_initialValue");
function og(e, t, n) {
	return t && (e = e.trim()), n && (e = de(e)), e;
}
var sg = {
	created(e, { modifiers: { lazy: t, trim: n, number: r } }, i) {
		e.parentNode && (e.type === "text" ? e[ag] = e.defaultValue.replace(/[\r\n]/g, "") : e.type === "textarea" && (e[ag] = e.defaultValue.replace(/\r\n?/g, "\n"))), e[ig] = tg(i);
		let a = r || i.props && i.props.type === "number";
		lh(e, t ? "change" : "input", (t) => {
			t.target.composing || e[ig](og(e.value, n, a));
		}), (n || a) && lh(e, "change", () => {
			e.value = og(e.value, n, a);
		}), t || (lh(e, "compositionstart", ng), lh(e, "compositionend", rg), lh(e, "change", rg));
	},
	mounted(e, { value: t, modifiers: { trim: n, number: r } }) {
		let i = t ?? "", a = e[ag];
		delete e[ag], a !== void 0 && (e.type === "text" || e.type === "textarea") && e.value !== a ? e[ig](og(e.value, n, r)) : e.value = i;
	},
	beforeUpdate(e, { value: t, oldValue: n, modifiers: { lazy: r, trim: i, number: a } }, o) {
		if (e[ig] = tg(o), e.composing) return;
		let s = (a || e.type === "number") && !/^0\d/.test(e.value) ? de(e.value) : e.value, c = t ?? "";
		if (s === c) return;
		let l = e.getRootNode();
		(l instanceof Document || l instanceof ShadowRoot) && l.activeElement === e && e.type !== "range" && (r && t === n || i && e.value.trim() === c) || (e.value = c);
	}
}, cg = {
	deep: !0,
	created(e, { value: t, modifiers: { number: n } }, r) {
		e._modelValue = t, lh(e, "change", () => {
			let t = Array.prototype.filter.call(e.options, (e) => e.selected).map((e) => n ? de(ug(e)) : ug(e)), r = e.multiple, i = r ? m(e._modelValue) ? new Set(t) : t : t[0], a = e._pendingValue = [r, r ? f(i) ? t.slice() : t : i];
			try {
				e[ig](i);
			} finally {
				oo(() => {
					e._pendingValue === a && (e._pendingValue = void 0);
				});
			}
		}), e[ig] = tg(r);
	},
	mounted(e, { value: t }) {
		lg(e, t);
	},
	beforeUpdate(e, { value: t }, n) {
		e._modelValue = t, e[ig] = tg(n);
	},
	updated(e, { value: t }) {
		let n = e._pendingValue;
		e._pendingValue = void 0, n && n[0] === e.multiple && function(e, t, n) {
			if (!n || f(e)) return ot(e, t);
			if (m(e)) {
				if (e.size !== t.length) return !1;
				for (let n of t) if (!e.has(n)) return !1;
				return !0;
			}
			return !1;
		}(t, n[1], n[0]) || lg(e, t);
	}
};
function lg(e, t) {
	let n = e.multiple, r = f(t);
	if (!n || r || m(t)) {
		for (let i = 0, a = e.options.length; i < a; i++) {
			let a = e.options[i], o = ug(a);
			if (n) {
				if (r) {
					let e = typeof o;
					a.selected = e === "string" || e === "number" ? t.some((e) => String(e) === String(o)) : st(t, o) > -1;
				} else a.selected = t.has(o);
			} else if (ot(ug(a), t)) {
				e.selectedIndex !== i && (e.selectedIndex = i);
				return;
			}
		}
		!n && e.selectedIndex !== -1 && (e.selectedIndex = -1);
	}
}
function ug(e) {
	return "_value" in e ? e._value : e.value;
}
var dg = [
	"ctrl",
	"shift",
	"alt",
	"meta"
], fg = {
	stop: (e) => e.stopPropagation(),
	prevent: (e) => e.preventDefault(),
	self: (e) => e.target !== e.currentTarget,
	ctrl: (e) => !e.ctrlKey,
	shift: (e) => !e.shiftKey,
	alt: (e) => !e.altKey,
	meta: (e) => !e.metaKey,
	left: (e) => "button" in e && e.button !== 0,
	middle: (e) => "button" in e && e.button !== 1,
	right: (e) => "button" in e && e.button !== 2,
	exact: (e, t) => dg.some((n) => e[`${n}Key`] && !t.includes(n))
}, pg = (e, t) => {
	if (!e) return e;
	let n = e._withMods ||= {}, r = t.join(".");
	return n[r] || (n[r] = ((n, ...r) => {
		for (let e = 0; e < t.length; e++) {
			let r = fg[t[e]];
			if (r && r(n, t)) return;
		}
		return e(n, ...r);
	}));
}, mg = /* @__PURE__ */ c({ patchProp: eg }, pm), hg, gg = ((...e) => {
	let t = (hg ||= function(e) {
		return function(e, t) {
			let n = pe();
			n.__VUE__ = !0;
			let { insert: r, remove: a, patchProp: o, createElement: s, createText: l, createComment: u, setText: f, setElementText: p, parentNode: m, nextSibling: h, setScopeId: _ = i, insertStaticContent: v } = e, b = (e, t, n, r = null, i = null, a = null, o = void 0, s = null, c = !!t.dynamicChildren) => {
				if (e === t) return;
				e && !hf(e, t) && (r = ct(e), D(e, i, a, !0), e = null), t.patchFlag === -2 && (c = !1, t.dynamicChildren = null), t.dynamicChildren && e && e.dynamicChildren && e.dynamicChildren.hasOnce && (t.dynamicChildren === ti && (t.dynamicChildren = []), t.dynamicChildren.hasOnce = !0);
				let { type: l, ref: u, shapeFlag: d } = t;
				switch (l) {
					case sf:
						x(e, t, n, r);
						break;
					case q:
						S(e, t, n, r);
						break;
					case cf:
						e ?? ee(t, n, r, o);
						break;
					case K:
						de(e, t, n, r, i, a, o, s, c);
						break;
					default: d & 1 ? ie(e, t, n, r, i, a, o, s, c) : d & 6 ? fe(e, t, n, r, i, a, o, s, c) : (d & 64 || d & 128) && l.process(e, t, n, r, i, a, o, s, c, lt);
				}
				u != null && i ? ec(u, e && e.ref, a, t || e, !t) : u == null && e && e.ref != null && ec(e.ref, null, a, e, !0);
			}, x = (e, t, n, i) => {
				if (e == null) r(t.el = l(t.children), n, i);
				else {
					let n = t.el = e.el;
					t.children !== e.children && f(n, t.children);
				}
			}, S = (e, t, n, i) => {
				e == null ? r(t.el = u(t.children || ""), n, i) : t.el = e.el;
			}, ee = (e, t, n, r) => {
				[e.el, e.anchor] = v(e.children, t, n, r, e.el, e.anchor);
			}, te = ({ el: e, anchor: t }, n, i) => {
				let a;
				for (; e && e !== t;) a = h(e), r(e, n, i), e = a;
				r(t, n, i);
			}, ne = ({ el: e, anchor: t }) => {
				let n;
				for (; e && e !== t;) n = h(e), a(e), e = n;
				a(t);
			}, ie = (e, t, n, r, i, a, o, s, c) => {
				if (t.type === "svg" ? o = "svg" : t.type === "math" && (o = "mathml"), e == null) ae(t, n, r, i, a, o, s, c);
				else {
					let n = e.el && e.el._isVueCE ? e.el : null;
					try {
						n && n._beginPatch(), le(e, t, i, a, o, s, c);
					} finally {
						n && n._endPatch();
					}
				}
			}, ae = (e, t, n, i, a, c, l, u) => {
				let d, f, { props: m, shapeFlag: h, transition: g, dirs: _ } = e;
				if (d = e.el = s(e.type, c, m && m.is, m), h & 8 ? p(d, e.children) : h & 16 && ce(e.children, d, null, i, a, _d(e, c), l, u), _ && ts(e, null, i, "created"), oe(d, e, e.scopeId, l, i), m) {
					for (let e in m) e !== "value" && !re(e) && o(d, e, null, m[e], c, i);
					"value" in m && o(d, "value", null, m.value, c), (f = m.onVnodeBeforeMount) && Q(f, i, e);
				}
				_ && ts(e, null, i, "beforeMount");
				let v = function(e, t) {
					return (!e || e && !e.pendingBranch) && t && !t.persisted;
				}(a, g);
				v && g.beforeEnter(d), r(d, t, n), ((f = m && m.onVnodeMounted) || v || _) && G(() => {
					f && Q(f, i, e), v && g.enter(d), _ && ts(e, null, i, "mounted");
				}, a);
			}, oe = (e, t, n, r, i) => {
				if (n && _(e, n), r) for (let t = 0; t < r.length; t++) _(e, r[t]);
				if (i) {
					let n = i.subTree;
					if (t === n || of(n.type) && (n.ssContent === t || n.ssFallback === t)) {
						let t = i.vnode;
						oe(e, t, t.scopeId, t.slotScopeIds, i.parent);
					}
				}
			}, ce = (e, t, n, r, i, a, o, s, c = 0) => {
				for (let l = c; l < e.length; l++) {
					let c = e[l] = s ? ap(e[l]) : ip(e[l]);
					b(null, c, t, n, r, i, a, o, s);
				}
			}, le = (e, t, n, r, i, a, s) => {
				let c = t.el = e.el, { patchFlag: l, dynamicChildren: u, dirs: d } = t;
				l |= e.patchFlag & 16;
				let f = e.props || E, m = t.props || E, h;
				if (n && ef(n, !1), (h = m.onVnodeBeforeUpdate) && Q(h, n, t, e), d && ts(t, e, n, "beforeUpdate"), n && ef(n, !0), u && (!e.dynamicChildren || e.dynamicChildren.length !== u.length) && (l = 0, s = !1, u = null), (f.innerHTML && m.innerHTML == null || f.textContent && m.textContent == null) && p(c, ""), u ? w(e.dynamicChildren, u, c, n, r, _d(t, i), a) : s || et(e, t, c, null, n, r, _d(t, i), a, !1), l > 0) {
					if (l & 16) ue(c, f, m, n, i);
					else if (l & 2 && f.class !== m.class && o(c, "class", null, m.class, i), l & 4 && o(c, "style", f.style, m.style, i), l & 8) {
						let e = t.dynamicProps;
						for (let t = 0; t < e.length; t++) {
							let r = e[t], a = f[r], s = m[r];
							(s !== a || r === "value") && o(c, r, a, s, i, n);
						}
					}
					l & 1 && e.children !== t.children && p(c, t.children);
				} else !s && u == null && ue(c, f, m, n, i);
				((h = m.onVnodeUpdated) || d) && G(() => {
					h && Q(h, n, t, e), d && ts(t, e, n, "updated");
				}, r);
			}, w = (e, t, n, r, i, a, o) => {
				for (let s = 0; s < t.length; s++) {
					let c = e[s], l = t[s], u = c.el || af(c), d = u && (c.type === K || !hf(c, l) || c.shapeFlag & 198) ? m(u) : n;
					b(c, l, d, null, r, i, a, o, !0);
				}
			}, ue = (e, t, n, r, i) => {
				if (t !== n) {
					if (t !== E) for (let a in t) !re(a) && !(a in n) && o(e, a, t[a], null, i, r);
					for (let a in n) {
						if (re(a)) continue;
						let s = n[a], c = t[a];
						s !== c && a !== "value" && o(e, a, c, s, i, r);
					}
					"value" in n && o(e, "value", t.value, n.value, i);
				}
			}, de = (e, t, n, i, a, o, s, c, u) => {
				let d = t.el = e ? e.el : l(""), f = t.anchor = e ? e.anchor : l(""), { patchFlag: p, dynamicChildren: m, slotScopeIds: h } = t;
				h && (c = c ? c.concat(h) : h), e == null ? (r(d, n, i), r(f, n, i), ce(t.children || [], n, f, a, o, s, c, u)) : p > 0 && p & 64 && m && e.dynamicChildren && e.dynamicChildren.length === m.length ? (w(e.dynamicChildren, m, n, a, o, s, c), (t.key != null || a && t === a.subTree) && tf(e, t, !0)) : et(e, t, n, f, a, o, s, c, u);
			}, fe = (e, t, n, r, i, a, o, s, c) => {
				t.slotScopeIds = s, e == null ? t.shapeFlag & 512 ? i.ctx.activate(t, n, r, o, c) : me(t, n, r, i, a, o, c) : he(e, t, c);
			}, me = (e, t, n, r, i, a, o) => {
				let s = e.component = function(e, t, n) {
					let r = e.type, i = (t ? t.appContext : e.appContext) || cp, a = {
						uid: lp++,
						vnode: e,
						type: r,
						parent: t,
						appContext: i,
						root: null,
						next: null,
						subTree: null,
						effect: null,
						update: null,
						job: null,
						scope: new dt(!0),
						render: null,
						proxy: null,
						exposed: null,
						exposeProxy: null,
						withProxy: null,
						provides: t ? t.provides : Object.create(i.provides),
						ids: t ? t.ids : [
							"",
							0,
							0
						],
						accessCache: null,
						renderCache: [],
						components: null,
						directives: null,
						propsOptions: sd(r, i),
						emitsOptions: lu(r, i),
						emit: null,
						emitted: null,
						propsDefaults: E,
						inheritAttrs: r.inheritAttrs,
						ctx: E,
						data: E,
						props: E,
						attrs: E,
						slots: E,
						refs: E,
						setupState: E,
						setupContext: null,
						suspense: n,
						suspenseId: n ? n.pendingId : 0,
						asyncDep: null,
						asyncResolved: !1,
						isMounted: !1,
						isUnmounted: !1,
						isDeactivated: !1,
						bc: null,
						c: null,
						bm: null,
						m: null,
						bu: null,
						u: null,
						um: null,
						bum: null,
						da: null,
						a: null,
						rtg: null,
						rtc: null,
						ec: null,
						sp: null
					};
					return a.ctx = { _: a }, a.root = t ? t.root : a, a.emit = su.bind(null, a), e.ce && e.ce(a), a;
				}(e, r, i);
				if (rc(e) && (s.ctx.renderer = lt), _p(s, !1, o), s.asyncDep) {
					if (i && i.registerDep(s, ge, o, a), !e.el) {
						let r = s.subTree = ep(q);
						S(null, r, t, n), e.placeholder = r.el;
					}
				} else ge(s, e, t, n, i, a, o);
			}, he = (e, t, n) => {
				let r = t.component = e.component;
				if (function(e, t, n) {
					let { props: r, children: i, component: a } = e, { props: o, children: s, patchFlag: c } = t, l = a.emitsOptions;
					if (t.dirs || t.transition) return !0;
					if (n && c >= 0) {
						if (c & 1024) return !0;
						if (c & 16) return r ? hu(r, o, l) : !!o;
						if (c & 8) {
							let e = t.dynamicProps;
							for (let t = 0; t < e.length; t++) {
								let n = e[t];
								if (gu(o, r, n) && !uu(l, n)) return !0;
							}
						}
					} else return (i || s) && (!s || !s.$stable) ? !0 : r === o ? !1 : r ? !o || hu(r, o, l) : !!o;
					return !1;
				}(e, t, n)) {
					if (r.asyncDep && !r.asyncResolved) {
						t.el = e.el, t.placeholder = e.placeholder, _e(r, t, n);
						return;
					}
					r.next = t, r.update();
				} else t.el = e.el, t.placeholder = e.placeholder, r.vnode = t;
			}, ge = (e, t, n, r, i, a, o) => {
				let s = () => {
					if (e.isMounted) {
						let { next: t, bu: n, u: r, parent: s, vnode: c } = e;
						{
							let n = nf(e);
							if (n) {
								t && (t.el = c.el, _e(e, t, o)), n.asyncDep.then(() => {
									G(() => {
										e.isUnmounted || l();
									}, i);
								});
								return;
							}
						}
						let u = t, d;
						ef(e, !1), t ? (t.el = c.el, _e(e, t, o)) : t = c, n && T(n), (d = t.props && t.props.onVnodeBeforeUpdate) && Q(d, s, t, c), ef(e, !0);
						let f = du(e), p = e.subTree;
						e.subTree = f, b(p, f, m(p.el), ct(p), e, i, a), t.el = f.el, u === null && _u(e, f.el), r && G(r, i), (d = t.props && t.props.onVnodeUpdated) && G(() => Q(d, s, t, c), i);
					} else {
						let o, { el: s, props: c } = t, { bm: l, m: u, parent: d, root: f, type: p } = e, m = nc(t);
						if (ef(e, !1), l && T(l), !m && (o = c && c.onVnodeBeforeMount) && Q(o, d, t), ef(e, !0), s && k) {
							let t = () => {
								e.subTree = du(e), k(s, e.subTree, e, i, null);
							};
							m && p.__asyncHydrate ? p.__asyncHydrate(s, e, t) : t();
						} else {
							f.ce && f.ce._hasShadowRoot() && f.ce._injectChildStyle(p, e.parent ? e.parent.type : void 0);
							let o = e.subTree = du(e);
							b(null, o, n, r, e, i, a), t.el = o.el;
						}
						if (u && G(u, i), !m && (o = c && c.onVnodeMounted)) {
							let e = t;
							G(() => Q(o, d, e), i);
						}
						(t.shapeFlag & 256 || d && nc(d.vnode) && d.vnode.shapeFlag & 256) && e.a && G(e.a, i), e.isMounted = !0, t = n = r = null;
					}
				};
				e.scope.on();
				let c = e.effect = new pt(s);
				e.scope.off();
				let l = e.update = c.run.bind(c), u = e.job = c.runIfDirty.bind(c);
				u.i = e, u.id = e.uid, c.scheduler = () => so(u), ef(e, !0), l();
			}, _e = (e, t, n) => {
				t.component = e;
				let r = e.vnode.props;
				e.vnode = t, e.next = null, function(e, t, n, r) {
					let { props: i, attrs: a, vnode: { patchFlag: o } } = e, s = /* @__PURE__ */ F(i), [c] = e.propsOptions, l = !1;
					if ((r || o > 0) && !(o & 16)) {
						if (o & 8) {
							let n = e.vnode.dynamicProps;
							for (let r = 0; r < n.length; r++) {
								let o = n[r];
								if (uu(e.emitsOptions, o)) continue;
								let u = t[o];
								if (c) {
									if (d(a, o)) u !== a[o] && (a[o] = u, l = !0);
									else {
										let t = C(o);
										i[t] = ad(c, s, t, u, e, !1);
									}
								} else u !== a[o] && (a[o] = u, l = !0);
							}
						}
					} else {
						id(e, t, i, a) && (l = !0);
						let r;
						for (let a in s) t && (d(t, a) || (r = se(a)) !== a && d(t, r)) || (c ? n && (n[a] !== void 0 || n[r] !== void 0) && (i[a] = ad(c, s, a, void 0, e, !0)) : delete i[a]);
						if (a !== s) for (let e in a) t && d(t, e) || (delete a[e], l = !0);
					}
					l && rr(e.attrs, "set", "");
				}(e, t.props, r, n), gd(e, t.children, n), un(), lo(e), dn();
			}, et = (e, t, n, r, i, a, o, s, c = !1) => {
				let l = e && e.children, u = e ? e.shapeFlag : 0, d = t.children, { patchFlag: f, shapeFlag: m } = t;
				if (f > 0) {
					if (f & 128) {
						nt(l, d, n, r, i, a, o, s, c);
						return;
					}
					if (f & 256) {
						tt(l, d, n, r, i, a, o, s, c);
						return;
					}
				}
				m & 8 ? (u & 16 && st(l, i, a), d !== l && p(n, d)) : u & 16 ? m & 16 ? nt(l, d, n, r, i, a, o, s, c) : st(l, i, a, !0) : (u & 8 && p(n, ""), m & 16 && ce(d, n, r, i, a, o, s, c));
			}, tt = (e, t, n, r, i, a, o, s, c) => {
				e ||= ti, t ||= ti;
				let l = e.length, u = t.length, d = Math.min(l, u), f = 0;
				for (; f < d; f++) {
					let r = t[f] = c ? ap(t[f]) : ip(t[f]);
					b(e[f], r, n, null, i, a, o, s, c);
				}
				l > u ? st(e, i, a, !0, !1, d) : ce(t, n, r, i, a, o, s, c, d);
			}, nt = (e, t, n, r, i, a, o, s, c) => {
				let l = 0, u = t.length, d = e.length - 1, f = u - 1;
				for (; l <= d && l <= f;) {
					let r = e[l], u = t[l] = c ? ap(t[l]) : ip(t[l]);
					if (hf(r, u)) b(r, u, n, null, i, a, o, s, c);
					else break;
					l++;
				}
				for (; l <= d && l <= f;) {
					let r = e[d], l = t[f] = c ? ap(t[f]) : ip(t[f]);
					if (hf(r, l)) b(r, l, n, null, i, a, o, s, c);
					else break;
					d--, f--;
				}
				if (l > d) {
					if (l <= f) {
						let e = f + 1, d = e < u ? t[e].el : r;
						for (; l <= f;) b(null, t[l] = c ? ap(t[l]) : ip(t[l]), n, d, i, a, o, s, c), l++;
					}
				} else if (l > f) for (; l <= d;) D(e[l], i, a, !0), l++;
				else {
					let p = l, m = l, h = /* @__PURE__ */ new Map();
					for (l = m; l <= f; l++) {
						let e = t[l] = c ? ap(t[l]) : ip(t[l]);
						e.key != null && h.set(e.key, l);
					}
					let g, _ = 0, v = f - m + 1, y = !1, x = 0, S = Array(v);
					for (l = 0; l < v; l++) S[l] = 0;
					for (l = p; l <= d; l++) {
						let r = e[l], u;
						if (_ >= v) D(r, i, a, !0);
						else {
							if (r.key != null) u = h.get(r.key);
							else for (g = m; g <= f; g++) if (S[g - m] === 0 && hf(r, t[g])) {
								u = g;
								break;
							}
							u === void 0 ? D(r, i, a, !0) : (S[u - m] = l + 1, u >= x ? x = u : y = !0, b(r, t[u], n, null, i, a, o, s, c), _++);
						}
					}
					let ee = y ? function(e) {
						let t = e.slice(), n = [0], r, i, a, o, s, c = e.length;
						for (r = 0; r < c; r++) {
							let c = e[r];
							if (c !== 0) {
								if (i = n[n.length - 1], e[i] < c) {
									t[r] = i, n.push(r);
									continue;
								}
								for (a = 0, o = n.length - 1; a < o;) s = a + o >> 1, e[n[s]] < c ? a = s + 1 : o = s;
								c < e[n[a]] && (a > 0 && (t[r] = n[a - 1]), n[a] = r);
							}
						}
						for (a = n.length, o = n[a - 1]; a-- > 0;) n[a] = o, o = t[o];
						return n;
					}(S) : ti;
					for (g = ee.length - 1, l = v - 1; l >= 0; l--) {
						let e = m + l, d = t[e], f = t[e + 1], p = e + 1 < u ? f.el || af(f) : r;
						S[l] === 0 ? b(null, d, n, p, i, a, o, s, c) : y && (g < 0 || l !== ee[g] ? rt(d, n, p, 2) : g--);
					}
				}
			}, rt = (e, t, n, i, o = null) => {
				let { el: s, type: c, transition: l, children: u, shapeFlag: d } = e;
				if (d & 6) rt(e.component.subTree, t, n, i);
				else if (d & 128) e.suspense.move(t, n, i);
				else if (d & 64) c.move(e, t, n, lt);
				else if (c === K) {
					r(s, t, n);
					for (let e = 0; e < u.length; e++) rt(u[e], t, n, i);
					r(e.anchor, t, n);
				} else if (c === cf) te(e, t, n);
				else if (i !== 2 && d & 1 && l) {
					if (i === 0) l.persisted && !s[ds] ? r(s, t, n) : (l.beforeEnter(s), r(s, t, n), G(() => l.enter(s), o));
					else {
						let { leave: i, delayLeave: o, afterLeave: c } = l, u = () => {
							e.ctx.isUnmounted ? a(s) : r(s, t, n);
						}, d = () => {
							let e = s._isLeaving || !!s[ds];
							s._isLeaving && s[ds](!0), l.persisted && !e ? u() : i(s, () => {
								u(), c && c();
							});
						};
						o ? o(s, u, d) : d();
					}
				} else r(s, t, n);
			}, D = (e, t, n, r = !1, i = !1) => {
				let { type: a, props: o, ref: s, children: c, dynamicChildren: l, shapeFlag: u, patchFlag: d, dirs: f, cacheIndex: p, memo: m } = e;
				if ((d === -2 || l && l.hasOnce) && (i = !1), s != null && (un(), ec(s, null, n, e, !0), dn()), p == null || e.ctx && e.ctx !== t || (t.renderCache[p] = void 0), u & 256) {
					t.ctx.deactivate(e);
					return;
				}
				let h = u & 1 && f, g = !nc(e), _;
				if (g && (_ = o && o.onVnodeBeforeUnmount) && Q(_, t, e), u & 6) ot(e.component, n, r);
				else {
					if (u & 128) {
						e.suspense.unmount(n, r);
						return;
					}
					h && ts(e, null, t, "beforeUnmount"), u & 64 ? e.type.remove(e, t, n, lt, r) : l && !l.hasOnce && (a !== K || d > 0 && d & 64) ? st(l, t, n, !1, !0) : (a === K && d & 384 || !i && u & 16) && st(c, t, n), r && it(e);
				}
				let v = m != null && p == null;
				(g && (_ = o && o.onVnodeUnmounted) || h || v) && G(() => {
					_ && Q(_, t, e), h && ts(e, null, t, "unmounted"), v && (e.el = null);
				}, n);
			}, it = (e) => {
				let { type: t, el: n, anchor: r, transition: i } = e, o = t === K;
				if (o && !i) {
					at(n, r);
					return;
				}
				if (t === cf) {
					ne(e), i && !i.persisted && i.afterLeave && i.afterLeave();
					return;
				}
				let s = o ? ms(e) : e, c = () => {
					o ? m(n) && at(n, r) : a(n), i && !i.persisted && i.afterLeave && i.afterLeave();
				};
				if (s && s.shapeFlag & 1 && i && !i.persisted) {
					let { leave: e, delayLeave: t } = i, n = s.el, r = () => e(n, c);
					t ? t(n, c, r) : r();
				} else c();
			}, at = (e, t) => {
				let n;
				for (; e !== t;) n = h(e), a(e), e = n;
				a(t);
			}, ot = (e, t, n) => {
				let { bum: r, scope: i, job: a, subTree: o, um: s, m: c, a: l } = e;
				rf(c), rf(l), r && T(r), i.stop(), a ? (a.flags |= 8, D(o, e, t, n)) : e.vnode.el && o && (o.transition = e.vnode.transition, D(o, e, t, n)), s && G(s, t), G(() => {
					e.isUnmounted = !0;
				}, t);
			}, st = (e, t, n, r = !1, i = !1, a = 0) => {
				for (let o = a; o < e.length; o++) D(e[o], t, n, r, i);
			}, ct = (e) => {
				if (e.shapeFlag & 6) return ct(e.component.subTree);
				if (e.shapeFlag & 128) return e.suspense.next();
				let t = h(e.anchor || e.el), n = t && t[ls];
				return n ? h(n) : t;
			}, O = (e, t, n) => {
				(function(e, t) {
					if (fo) {
						e();
						return;
					}
					let n = t === void 0 ? void 0 : new Set(H);
					e(), fo = !0;
					try {
						lo(void 0, t), uo(void 0, n, t);
					} finally {
						fo = !1;
					}
				})(() => {
					e == null ? t._vnode && D(t._vnode, null, null, !0) : b(t._vnode || null, e, t, null, null, null, n), t._vnode = e;
				}, e && t._vnode ? void 0 : e && e.component ? e.component.uid : lp);
			}, lt = {
				p: b,
				um: D,
				m: rt,
				r: it,
				mt: me,
				mc: ce,
				pc: et,
				pbc: w,
				n: ct,
				o: e
			}, ut, k;
			return {
				render: O,
				hydrate: ut,
				createApp: function(e, t) {
					return function(t, n = null) {
						g(t) || (t = c({}, t)), n != null && !y(n) && (n = null);
						let r = ru(), i = /* @__PURE__ */ new WeakSet(), a = [], o = !1, s = r.app = {
							_uid: iu++,
							_component: t,
							_props: n,
							_container: null,
							_context: r,
							_instance: null,
							version: am,
							get config() {
								return r.config;
							},
							set config(e) {},
							use(e, ...t) {
								return i.has(e) || (e && g(e.install) ? (i.add(e), e.install(s, ...t)) : g(e) && (i.add(e), e(s, ...t))), s;
							},
							mixin(e) {
								return r.mixins.includes(e) || r.mixins.push(e), s;
							},
							component(e, t) {
								return t ? (r.components[e] = t, s) : r.components[e];
							},
							directive(e, t) {
								return t ? (r.directives[e] = t, s) : r.directives[e];
							},
							mount(i, a, c) {
								if (!o) {
									let a = s._ceVNode || ep(t, n);
									return a.appContext = r, c === !0 ? c = "svg" : c === !1 && (c = void 0), e(a, i, c), o = !0, s._container = i, i.__vue_app__ = s, rm(a.component);
								}
							},
							onUnmount(e) {
								a.push(e);
							},
							unmount() {
								o && (z(a, s._instance, 16), e(null, s._container), delete s._container.__vue_app__);
							},
							provide(e, t) {
								return r.provides[e] = t, s;
							},
							runWithContext(e) {
								let t = au;
								au = s;
								try {
									return e();
								} finally {
									au = t;
								}
							}
						};
						return s;
					};
				}(O, ut)
			};
		}(e);
	}(mg)).createApp(...e), { mount: n } = t;
	return t.mount = (e) => {
		let r = _(e) ? document.querySelector(e) : e;
		if (!r) return;
		let i = t._component;
		g(i) || i.render || i.template || (i.template = r.innerHTML), r.nodeType === 1 && (r.textContent = "");
		let a = n(r, !1, function(e) {
			if (e instanceof SVGElement) return "svg";
			if (typeof MathMLElement == "function" && e instanceof MathMLElement) return "mathml";
		}(r));
		return r instanceof Element && (r.removeAttribute("v-cloak"), r.setAttribute("data-v-app", "")), a;
	}, t;
});
// client/api.ts
async function _g(e, t, n = t === void 0 ? "GET" : "POST") {
	let r = await fetch(`/api${e}`, {
		method: n,
		credentials: "same-origin",
		headers: t === void 0 ? {} : { "Content-Type": "application/json" },
		body: t === void 0 ? void 0 : JSON.stringify(t)
	}), i = await r.json();
	if (!r.ok) throw Error(i.message || "Request failed.");
	return i;
}
// client/CollaborationDemo.vue?vue&type=script&setup=true&lang.ts
var e_ = {
	class: "space-y-6",
	"aria-label": "Collaboration demo"
}, t_ = { class: "flex flex-wrap items-end gap-4 rounded-xl border border-border p-4" }, n_ = { key: 0 }, r_ = {
	role: "status",
	class: "py-2 text-sm"
}, i_ = { class: "text-sm text-muted-fg" }, a_ = {
	key: 0,
	role: "alert"
}, o_ = {
	key: 2,
	role: "alert",
	class: "text-destructive"
}, s_ = { class: "grid gap-6 lg:grid-cols-[1fr_280px]" }, c_ = { class: "min-w-0" }, l_ = { class: "mb-2 flex justify-between text-sm" }, u_ = ["points", "stroke"], d_ = ["points", "stroke"], f_ = ["transform"], p_ = ["fill"], m_ = ["fill"], h_ = { class: "space-y-5" }, g_ = { class: "mt-2 space-y-1" }, __ = {
	key: 0,
	class: "mt-2 text-sm text-muted-fg"
}, e1 = {
	"aria-label": "Room activity",
	class: "space-y-1 text-xs text-muted-fg"
}, t1 = {
	"aria-label": "Chat messages",
	class: "my-3 max-h-60 space-y-3 overflow-y-auto"
}, n1 = {
	key: 0,
	class: "text-sm text-muted-fg"
}, r1 = ["disabled"], i1 = ["disabled"], 
// client/CollaborationDemo.vue
a1 = /*@__PURE__*/ function(e, t) {
	return g(e) ? /* @__PURE__ */ c({ name: e.name }, t, { setup: e }) : e;
}({
	__name: "CollaborationDemo",
	props: { user: {} },
	setup(e) {
		let t = e, n = new URL(location.href).searchParams.get("room"), r = /* @__PURE__ */ R(n && [
			"lobby",
			"members",
			"studio"
		].includes(n) ? n : "lobby"), i = /* @__PURE__ */ R("closed"), a = /* @__PURE__ */ R(!1), o = /* @__PURE__ */ R(""), s = /* @__PURE__ */ R("Guest"), c = /* @__PURE__ */ R("#6366f1"), l = /* @__PURE__ */ R([]), u = /* @__PURE__ */ R([]), d = /* @__PURE__ */ R([]), f = /* @__PURE__ */ R([]), p = /* @__PURE__ */ R([]), m = /* @__PURE__ */ R(""), h = /* @__PURE__ */ R(""), g = /* @__PURE__ */ R(""), _, v = 0, y = null;
		function b() {
			_?.send({
				type: "profile",
				name: s.value.trim() || "Guest",
				color: c.value
			});
		}
		function x() {
			_?.close(), a.value = !1, u.value = [], f.value = [], l.value = [], d.value = [], p.value = [], y = null, g.value = "";
			let e = new ie({
				url: `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/ws/rooms/${r.value}`,
				auth: r.value === "lobby" ? "public" : "cookie",
				onState(t) {
					_ === e && (i.value = t, t !== "connected" && (a.value = !1, u.value = [], p.value = [], y = null));
				},
				onMessage(t) {
					if (_ !== e || !t || typeof t != "object") return;
					let n = t;
					if (n.type === "history-start" && (l.value = [], d.value = n.messages, o.value = n.id, a.value = !1), n.type === "history-end" && (a.value = !0, b()), n.type === "stroke" && l.value.push(n.stroke), n.type === "chat" && (d.value = [...d.value, n.message].slice(-50)), n.type === "presence" && (u.value = n.participants), n.type === "presence-upsert" && (u.value = [...u.value.filter((e) => e.id !== n.participant.id), n.participant]), n.type === "presence-remove" && (u.value = u.value.filter((e) => e.id !== n.id)), n.type === "cursor") {
						let e = u.value.find((e) => e.id === n.id);
						e && (e.cursor = n.point);
					}
					(n.type === "joined" || n.type === "left") && (f.value = [`${n.name} ${n.type === "joined" ? "joined" : "left"} the room`, ...f.value].slice(0, 8)), n.type === "error" && (g.value = n.message);
				}
			});
			_ = e, e.connect();
		}
		function S() {
			_?.close();
		}
		async function ee() {
			try {
				await _g("/rooms/studio/join", { code: h.value }), x();
			} catch (e) {
				g.value = e instanceof Error ? e.message : "Unable to join.";
			}
		}
		function te(e) {
			let t = e.currentTarget.getBoundingClientRect();
			return {
				x: Math.max(0, Math.min(1, (e.clientX - t.left) / t.width)),
				y: Math.max(0, Math.min(1, (e.clientY - t.top) / t.height))
			};
		}
		function ne(e) {
			a.value && y === null && e.button === 0 && (y = e.pointerId, e.currentTarget.setPointerCapture(y), p.value = [te(e)]);
		}
		function re(e) {
			if (!a.value) return;
			let t = te(e);
			Date.now() - v > 100 && (v = Date.now(), _?.send({
				type: "cursor",
				point: t
			})), y === e.pointerId && p.value.length < 200 && p.value.push(t);
		}
		function ae(e) {
			y === e.pointerId && (p.value.length === 1 && p.value.push(te(e)), _?.send({
				type: "stroke",
				color: c.value,
				points: p.value
			}) || (g.value = "Disconnected: this stroke was not saved."), p.value = [], y = null);
		}
		function C() {
			p.value = [], y = null;
		}
		function oe(e) {
			return e.map((e) => `${e.x * 1e3},${e.y * 600}`).join(" ");
		}
		function se() {
			m.value.trim() && _?.send({
				type: "chat",
				text: m.value.trim()
			}) && (m.value = "");
		}
		return as(r, function() {
			let e = new URL(location.href);
			e.searchParams.set("room", r.value), history.replaceState(null, "", e), x();
		}), as(() => t.user?.id, x), dc(x), hc(() => _?.close()), (t, n) => (Y(), X("section", e_, [
			n[21] ||= Z("div", null, [
				Z("p", { class: "text-sm uppercase tracking-widest text-muted-fg" }, "WebSocket playground"),
				Z("h1", { class: "mt-2 text-3xl font-semibold" }, "A room for ideas."),
				Z("p", { class: "mt-3 text-muted-fg" }, "Chat, draw and see who is here. Open this page in another tab to collaborate. Refresh to reload saved drawings and recent chat.")
			], -1),
			Z("div", t_, [
				Z("div", null, [n[7] ||= Z("label", { for: "collaboration-room" }, "Room", -1), es(Z("select", {
					id: "collaboration-room",
					"onUpdate:modelValue": n[0] ||= (e) => r.value = e,
					class: "form-input mt-1"
				}, [...n[6] ||= [
					Z("option", { value: "lobby" }, "Public lobby", -1),
					Z("option", { value: "members" }, "Signed-in members", -1),
					Z("option", { value: "studio" }, "Gated studio", -1)
				]], 512), [[cg, r.value]])]),
				r.value === "lobby" ? (Y(), X("label", n_, [n[8] ||= np("Guest name", -1), es(Z("input", {
					"onUpdate:modelValue": n[1] ||= (e) => s.value = e,
					class: "form-input mt-1",
					maxlength: "32",
					onChange: b
				}, null, 544), [[sg, s.value]])])) : rp("v-if", !0),
				Z("label", null, [n[9] ||= np("Drawing color", -1), es(Z("input", {
					"onUpdate:modelValue": n[2] ||= (e) => c.value = e,
					type: "color",
					class: "mt-1 block h-10 w-16",
					onChange: b
				}, null, 544), [[sg, c.value]])]),
				Z("p", r_, O(i.value) + " · " + O(u.value.length) + " here", 1),
				Z("button", {
					class: "rounded-lg border border-border px-3 py-2",
					onClick: x
				}, "Reconnect"),
				Z("button", {
					class: "rounded-lg border border-border px-3 py-2",
					onClick: S
				}, "Leave room")
			]),
			Z("p", i_, O(r.value === "lobby" ? "Public endpoint: no account required. Even signed-in visitors join as guests." : r.value === "members" ? "Authenticated endpoint: the server verifies your session before accepting the connection and each action." : "Gated endpoint: a valid session is not enough. The server also checks your room grant."), 1),
			r.value !== "lobby" && !e.user ? (Y(), X("p", a_, "Sign in using the navigation above to enter this room.")) : rp("v-if", !0),
			r.value === "studio" && e.user && !a.value ? (Y(), X("form", {
				key: 1,
				class: "flex flex-wrap items-end gap-3",
				onSubmit: pg(ee, ["prevent"])
			}, [
				Z("label", null, [n[10] ||= np("Room code", -1), es(Z("input", {
					"onUpdate:modelValue": n[3] ||= (e) => h.value = e,
					class: "form-input mt-1",
					required: "",
					maxlength: "128"
				}, null, 512), [[sg, h.value]])]),
				n[11] ||= Z("button", { class: "rounded-lg border border-border px-4 py-2" }, "Join studio", -1),
				n[12] ||= Z("p", { class: "text-sm text-muted-fg" }, "Local demo default: draw-together. Set DEMO_ROOM_CODE on your server.", -1)
			], 32)) : rp("v-if", !0),
			g.value ? (Y(), X("p", o_, O(g.value), 1)) : rp("v-if", !0),
			Z("div", s_, [Z("div", c_, [
				Z("div", l_, [n[13] ||= Z("h2", { class: "font-semibold" }, "Shared whiteboard", -1), Z("span", null, O(l.value.length) + "/500 saved strokes", 1)]),
				(Y(), X("svg", {
					"aria-label": "Shared drawing canvas",
					role: "img",
					viewBox: "0 0 1000 600",
					preserveAspectRatio: "none",
					class: "aspect-[5/3] w-full touch-none rounded-xl border border-border bg-white",
					style: me({ cursor: a.value ? "crosshair" : "not-allowed" }),
					onPointerdown: pg(ne, ["prevent"]),
					onPointermove: re,
					onPointerup: ae,
					onPointercancel: C,
					onLostpointercapture: C,
					onPointerleave: n[4] ||= (e) => oa(_)?.send({
						type: "cursor",
						point: null
					})
				}, [
					n[14] ||= Z("defs", null, [Z("pattern", {
						id: "board-grid",
						width: "25",
						height: "25",
						patternUnits: "userSpaceOnUse"
					}, [Z("circle", {
						cx: "1",
						cy: "1",
						r: "1",
						fill: "#d1d5db"
					})])], -1),
					n[15] ||= Z("rect", {
						width: "1000",
						height: "600",
						fill: "url(#board-grid)"
					}, null, -1),
					(Y(!0), X(K, null, rl(l.value, (e) => (Y(), X("polyline", {
						key: e.id,
						points: oe(e.points),
						stroke: e.color,
						fill: "none",
						"stroke-width": "4",
						"stroke-linecap": "round",
						"stroke-linejoin": "round"
					}, null, 8, u_))), 128)),
					Z("polyline", {
						points: oe(p.value),
						stroke: c.value,
						fill: "none",
						"stroke-width": "4",
						"stroke-linecap": "round",
						"stroke-linejoin": "round"
					}, null, 8, d_),
					(Y(!0), X(K, null, rl(u.value, (e) => (Y(), X(K, { key: e.id }, [e.id !== o.value && e.cursor ? (Y(), X("g", {
						key: 0,
						transform: `translate(${e.cursor.x * 1e3},${e.cursor.y * 600})`,
						"pointer-events": "none"
					}, [Z("path", {
						d: "M0 0 L0 18 L5 13 L11 24 L15 22 L9 11 L17 10 Z",
						fill: e.color,
						stroke: "white"
					}, null, 8, p_), Z("text", {
						x: "20",
						y: "25",
						fill: e.color,
						"font-size": "16"
					}, O(e.name), 9, m_)], 8, f_)) : rp("v-if", !0)], 64))), 128))
				], 36)),
				n[16] ||= Z("p", { class: "mt-2 text-xs text-muted-fg" }, "Drawings are shared when you release the pointer. Cursors are live. Presence counts tabs, not unique accounts. Public content is visible to everyone in the lobby.", -1)
			]), Z("aside", h_, [
				Z("div", null, [
					n[17] ||= Z("h2", { class: "font-semibold" }, "In this room", -1),
					Z("ul", g_, [(Y(!0), X(K, null, rl(u.value, (e) => (Y(), X("li", {
						key: e.id,
						class: "flex items-center gap-2 text-sm"
					}, [Z("span", {
						class: "h-2 w-2 rounded-full",
						style: me({ background: e.color })
					}, null, 4), np(O(e.name) + O(e.id === o.value ? " (you)" : ""), 1)]))), 128))]),
					u.value.length ? rp("v-if", !0) : (Y(), X("p", __, "No live presence while disconnected."))
				]),
				Z("ol", e1, [(Y(!0), X(K, null, rl(f.value, (e, t) => (Y(), X("li", { key: t }, O(e), 1))), 128))]),
				Z("div", null, [
					n[20] ||= Z("h2", { class: "font-semibold" }, "Room chat", -1),
					Z("div", t1, [d.value.length ? rp("v-if", !0) : (Y(), X("p", n1, "Say hello.")), (Y(!0), X(K, null, rl(d.value, (e) => (Y(), X("p", {
						key: e.id,
						class: "break-words text-sm"
					}, [
						Z("strong", null, O(e.author), 1),
						n[18] ||= Z("br", null, null, -1),
						np(O(e.text), 1)
					]))), 128))]),
					Z("form", {
						class: "space-y-2",
						onSubmit: pg(se, ["prevent"])
					}, [
						n[19] ||= Z("label", {
							class: "sr-only",
							for: "chat-message"
						}, "Chat message", -1),
						es(Z("input", {
							id: "chat-message",
							"onUpdate:modelValue": n[5] ||= (e) => m.value = e,
							class: "form-input",
							placeholder: "Say something…",
							maxlength: "500",
							disabled: !a.value,
							required: ""
						}, null, 8, r1), [[sg, m.value]]),
						Z("button", {
							class: "rounded-lg border border-border px-4 py-2 text-sm",
							disabled: !a.value
						}, "Send message", 8, i1)
					], 32)
				])
			])])
		]));
	}
});
(
// client/notesRooms.ts
async function() {
	let e = document.getElementById("notes-rooms");
	if (!e) return;
	let { user: t } = await _g("/me").catch(() => ({ user: null }));
	gg(a1, { user: t }).mount(e);
})();
