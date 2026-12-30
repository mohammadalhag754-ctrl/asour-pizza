// طبقة البيانات الموحدة: تدعم Firebase Firestore (لحظياً) + الوضع التجريبي المحلي (LocalStorage)

import {
  db,
  collection,
  doc,
  getDoc,
  getDocs,
  setDoc,
  addDoc,
  updateDoc,
  deleteDoc,
  query,
  orderBy,
  limit,
  onSnapshot,
  writeBatch,
  runTransaction,
  serverTimestamp
} from "../firebase-config.js";
import { toMillis, normalizeArabic } from "./utils.js";

const DEMO_STORAGE_KEY = "pizza_warehouse_demo_v2";

const DEFAULT_BRANCHES = [
  { id: "branch-olaya", name: "فرع العليا", code: "BR-01", city: "الرياض", phone: "0501234501", manager: "خالد العتيبي", active: true },
  { id: "branch-malqa", name: "فرع الملقا", code: "BR-02", city: "الرياض", phone: "0501234502", manager: "سارة الدوسري", active: true },
  { id: "branch-narjis", name: "فرع النرجس", code: "BR-03", city: "الرياض", phone: "0501234503", manager: "فهد الشمري", active: true },
  { id: "branch-hittin", name: "فرع حطين", code: "BR-04", city: "الرياض", phone: "0501234504", manager: "أحمد الحربي", active: true }
];

function loadDemoState() {
  try {
    const raw = localStorage.getItem(DEMO_STORAGE_KEY);
    if (raw) {
      const parsed = JSON.parse(raw);
      if (parsed && Array.isArray(parsed.items)) {
        return parsed;
      }
    }
  } catch {
    // ignore storage read error
  }
  const initial = {
    categories: [],
    branches: [...DEFAULT_BRANCHES],
    items: [],
    orders: [],
    movements: [],
    orderSeq: 101
  };
  saveDemoState(initial);
  return initial;
}

function saveDemoState(state) {
  try {
    localStorage.setItem(DEMO_STORAGE_KEY, JSON.stringify(state));
  } catch {
    // ignore quota error
  }
}

export class WarehouseStore {
  constructor() {
    this.mode = "firebase"; // "firebase" | "demo"
    this.unsubs = [];
    this.demoListeners = new Set();
    this.demoState = null;
  }

  setMode(mode) {
    this.cleanup();
    this.mode = mode;
    if (mode === "demo") {
      this.demoState = loadDemoState();
    }
  }

  cleanup() {
    this.unsubs.forEach((fn) => {
      try {
        fn();
      } catch {
        // ignore
      }
    });
    this.unsubs = [];
    this.demoListeners.clear();
  }

  resetDemoData() {
    localStorage.removeItem(DEMO_STORAGE_KEY);
    this.demoState = loadDemoState();
    this._emitDemo();
  }

  _emitDemo() {
    if (!this.demoState) return;
    saveDemoState(this.demoState);
    this.demoListeners.forEach((cb) => cb(this.demoState));
  }

  // ---------- قراءة بيانات المستخدم ----------
  async getUserProfile(uid) {
    if (this.mode === "demo") {
      return null;
    }
    const snap = await getDoc(doc(db, "users", uid));
    return snap.exists() ? { id: snap.id, ...snap.data() } : null;
  }

  async saveUserProfile(uid, profileData) {
    if (this.mode === "demo") return profileData;
    await setDoc(doc(db, "users", uid), {
      ...profileData,
      updatedAt: serverTimestamp()
    }, { merge: true });
    return profileData;
  }

  // ---------- الاشتراك اللحظي في البيانات ----------
  subscribeAll({ onCategories, onItems, onBranches, onOrders, onMovements, onError }) {
    this.cleanup();

    if (this.mode === "demo") {
      if (!this.demoState) this.demoState = loadDemoState();
      const push = (st) => {
        onCategories([...st.categories].sort((a, b) => (a.order || 0) - (b.order || 0)));
        onItems([...st.items]);
        onBranches([...st.branches]);
        onOrders([...st.orders].sort((a, b) => toMillis(b.createdAt) - toMillis(a.createdAt)));
        onMovements([...st.movements].sort((a, b) => toMillis(b.createdAt) - toMillis(a.createdAt)));
      };
      this.demoListeners.add(push);
      push(this.demoState);
      return () => this.demoListeners.delete(push);
    }

    // Firestore Real-time Listeners
    const safeErr = (label) => (err) => {
      console.error(`Firestore error (${label}):`, err);
      if (onError) onError(err, label);
    };

    const uCats = onSnapshot(collection(db, "categories"), (snap) => {
      const list = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
      onCategories(list.sort((a, b) => (a.order || 0) - (b.order || 0)));
    }, safeErr("categories"));

    const uItems = onSnapshot(collection(db, "items"), (snap) => {
      const list = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
      onItems(list);
    }, safeErr("items"));

    const uBranches = onSnapshot(collection(db, "branches"), (snap) => {
      const list = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
      onBranches(list);
    }, safeErr("branches"));

    const qOrders = query(collection(db, "orders"), orderBy("createdAt", "desc"), limit(150));
    const uOrders = onSnapshot(qOrders, (snap) => {
      const list = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
      onOrders(list);
    }, safeErr("orders"));

    const qMov = query(collection(db, "movements"), orderBy("createdAt", "desc"), limit(200));
    const uMov = onSnapshot(qMov, (snap) => {
      const list = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
      onMovements(list);
    }, safeErr("movements"));

    this.unsubs.push(uCats, uItems, uBranches, uOrders, uMov);
    return () => this.cleanup();
  }

  // ---------- مسح الأصناف التجريبية/القديمة (items & products) ----------
  async clearAllItems() {
    if (this.mode === "demo") {
      const removed = this.demoState.items.length;
      this.demoState.items = [];
      this.demoState.categories = [];
      this._emitDemo();
      return removed;
    }

    let removed = 0;
    const deleteCollectionDocs = async (colName) => {
      try {
        const snap = await getDocs(collection(db, colName));
        if (snap.empty) return 0;
        const docs = snap.docs;
        const CHUNK_SIZE = 400;
        for (let i = 0; i < docs.length; i += CHUNK_SIZE) {
          const batch = writeBatch(db);
          docs.slice(i, i + CHUNK_SIZE).forEach((d) => batch.delete(d.ref));
          await batch.commit();
        }
        return docs.length;
      } catch (err) {
        console.warn(`Could not clear collection ${colName}:`, err);
        return 0;
      }
    };

    removed += await deleteCollectionDocs("items");
    await deleteCollectionDocs("categories");
    return removed;
  }

  // ---------- الأصناف ----------
  async saveItem(itemData, isEdit = false) {
    const cleanSku = String(itemData.sku || "").trim().toUpperCase().replace(/\//g, "-");
    const id = isEdit ? itemData.id : (cleanSku || `ITM-${Date.now().toString().slice(-5)}`);
    const stockVal = Number(itemData.stockQty ?? itemData.stock) || 0;
    const payload = {
      sku: cleanSku || id,
      name: String(itemData.name || "").trim(),
      categoryId: itemData.categoryId,
      unit: String(itemData.unit || "وحدة").trim(),
      stock: stockVal,
      stockQty: stockVal,
      minStock: Number(itemData.minStock) || 0,
      cost: Number(itemData.cost) || 0,
      supplier: String(itemData.supplier || "").trim(),
      step: Number(itemData.step) || 1
    };

    if (this.mode === "demo") {
      const idx = this.demoState.items.findIndex((i) => i.id === id);
      if (idx >= 0) {
        this.demoState.items[idx] = { ...this.demoState.items[idx], ...payload, id, updatedAt: Date.now() };
      } else {
        this.demoState.items.push({ ...payload, id, updatedAt: Date.now() });
      }
      this._emitDemo();
      return id;
    }

    await setDoc(doc(db, "items", id), {
      ...payload,
      updatedAt: serverTimestamp()
    }, { merge: true });
    return id;
  }

  async deleteItem(itemId) {
    if (this.mode === "demo") {
      this.demoState.items = this.demoState.items.filter((i) => i.id !== itemId);
      this._emitDemo();
      return;
    }
    await deleteDoc(doc(db, "items", itemId));
  }

  // ---------- مزامنة المنتجات من Google Sheets CSV ----------
  // القواعد:
  // - الأصناف الجديدة تُضاف برصيد 0 (stock: 0 و stockQty: 0)
  // - الأصناف الموجودة تُحدَّث حسب الكود (sku) بدون لمس أو تصفير stock / stockQty
  async syncItemsFromCsv(csvRows, existingItems = [], existingCategories = []) {
    if (!Array.isArray(csvRows) || csvRows.length < 2) {
      throw new Error("الملف فارغ أو لا يحتوي على صفوف بيانات");
    }

    // بناء فهرس التصنيفات الحالية بالاسم الموحّد
    const catByNormName = new Map();
    const allCats = [...existingCategories];
    let maxCatOrder = allCats.reduce((m, c) => Math.max(m, Number(c.order) || 0), 0);
    allCats.forEach((c) => {
      catByNormName.set(normalizeArabic(c.name), c);
      catByNormName.set(normalizeArabic(c.id), c);
    });

    const newCategories = [];
    const resolveCategoryId = (rawCatName) => {
      const cleanName = String(rawCatName || "").trim() || "عام";
      const key = normalizeArabic(cleanName);
      if (catByNormName.has(key)) return catByNormName.get(key).id;

      // إنشاء تصنيف جديد تلقائياً إذا لم يكن موجوداً
      const slug =
        cleanName
          .toLowerCase()
          .replace(/[^\u0600-\u06FFa-z0-9]+/g, "-")
          .replace(/^-+|-+$/g, "") || `cat-${Date.now().toString(36)}`;
      const catId = `cat-${slug}`;
      const newCat = { id: catId, name: cleanName, icon: "package", order: ++maxCatOrder };
      catByNormName.set(key, newCat);
      newCategories.push(newCat);
      return catId;
    };

    // فهرسة الأصناف الموجودة حسب sku (بحروف كبيرة وبدون مسافات)
    const itemBySku = new Map();
    const sourceItems = this.mode === "demo" ? (this.demoState?.items || []) : existingItems;
    sourceItems.forEach((it) => {
      const skuKey = String(it.sku || it.id || "").trim().toUpperCase();
      if (skuKey) itemBySku.set(skuKey, it);
    });

    // تخطي الصف الأول (العناوين: الكود, اسم الصنف, التصنيف, الوحدة, رابط الصورة)
    const dataRows = csvRows.slice(1);
    const toCreate = [];
    const toUpdate = [];
    let skipped = 0;

    dataRows.forEach((cols) => {
      const sku = String(cols[0] || "").trim().toUpperCase().replace(/\//g, "-");
      const name = String(cols[1] || "").trim();
      const categoryName = String(cols[2] || "").trim();
      const unit = String(cols[3] || "").trim() || "وحدة";
      const imageUrl = String(cols[4] || "").trim();

      if (!sku || !name) {
        skipped++;
        return;
      }

      const categoryId = resolveCategoryId(categoryName);
      const existing = itemBySku.get(sku);

      if (existing) {
        toUpdate.push({
          id: existing.id || sku,
          payload: { sku, name, categoryId, unit, imageUrl }
        });
      } else {
        const created = {
          id: sku,
          sku,
          name,
          categoryId,
          unit,
          imageUrl,
          stock: 0,
          stockQty: 0,
          minStock: 0,
          cost: 0,
          supplier: "",
          step: 1
        };
        itemBySku.set(sku, created);
        toCreate.push(created);
      }
    });

    if (this.mode === "demo") {
      if (newCategories.length) {
        this.demoState.categories.push(...newCategories);
      }
      toUpdate.forEach(({ id, payload }) => {
        const idx = this.demoState.items.findIndex((i) => i.id === id);
        if (idx >= 0) {
          // الحفاظ الكامل على stock / stockQty وعدم لمسهما
          this.demoState.items[idx] = {
            ...this.demoState.items[idx],
            ...payload,
            updatedAt: Date.now()
          };
        }
      });
      toCreate.forEach((item) => {
        this.demoState.items.push({ ...item, updatedAt: Date.now() });
      });
      this._emitDemo();
      return { added: toCreate.length, updated: toUpdate.length, skipped };
    }

    // Firestore: الكتابة على دفعات (أقل من حد 500 عملية لكل batch)
    const ops = [];
    newCategories.forEach((cat) => {
      ops.push({ type: "set", ref: doc(db, "categories", cat.id), data: cat });
    });
    toUpdate.forEach(({ id, payload }) => {
      // updateDoc لا يلمس stock أو stockQty إطلاقاً
      ops.push({
        type: "update",
        ref: doc(db, "items", id),
        data: { ...payload, updatedAt: serverTimestamp() }
      });
    });
    toCreate.forEach((item) => {
      const { id, ...rest } = item;
      ops.push({
        type: "set",
        ref: doc(db, "items", id),
        data: { ...rest, updatedAt: serverTimestamp() }
      });
    });

    const CHUNK_SIZE = 400;
    for (let i = 0; i < ops.length; i += CHUNK_SIZE) {
      const batch = writeBatch(db);
      ops.slice(i, i + CHUNK_SIZE).forEach((op) => {
        if (op.type === "update") batch.update(op.ref, op.data);
        else batch.set(op.ref, op.data, { merge: true });
      });
      await batch.commit();
    }

    return { added: toCreate.length, updated: toUpdate.length, skipped };
  }

  // ---------- استلام بضاعة (IN) أو تسوية جرد (ADJUST) ----------
  async receiveStock({ itemId, qty, supplier, reference, note, userName }) {
    const added = Number(qty);
    if (!Number.isFinite(added) || added <= 0) {
      throw new Error("الكمية يجب أن تكون أكبر من صفر");
    }

    if (this.mode === "demo") {
      const item = this.demoState.items.find((i) => i.id === itemId);
      if (!item) throw new Error("الصنف غير موجود");
      const beforeQty = Number(item.stockQty ?? item.stock) || 0;
      const afterQty = beforeQty + added;
      item.stock = afterQty;
      item.stockQty = afterQty;
      if (supplier) item.supplier = supplier;
      item.updatedAt = Date.now();
      this.demoState.movements.unshift({
        id: `MOV-${Date.now()}`,
        type: "IN",
        itemId: item.id,
        sku: item.sku,
        itemName: item.name,
        unit: item.unit,
        qty: added,
        beforeQty,
        afterQty,
        reference: reference || "توريد مباشر",
        supplier: supplier || item.supplier || "",
        note: note || "",
        userName: userName || "مدير المستودع",
        createdAt: Date.now()
      });
      this._emitDemo();
      return { beforeQty, afterQty };
    }

    const itemRef = doc(db, "items", itemId);
    const movRef = doc(collection(db, "movements"));
    return runTransaction(db, async (tx) => {
      const snap = await tx.get(itemRef);
      if (!snap.exists()) throw new Error("الصنف غير موجود");
      const data = snap.data();
      const beforeQty = Number(data.stockQty ?? data.stock) || 0;
      const afterQty = beforeQty + added;
      const updatePayload = { stock: afterQty, stockQty: afterQty, updatedAt: serverTimestamp() };
      if (supplier) updatePayload.supplier = supplier;
      tx.update(itemRef, updatePayload);
      tx.set(movRef, {
        type: "IN",
        itemId,
        sku: data.sku || itemId,
        itemName: data.name,
        unit: data.unit,
        qty: added,
        beforeQty,
        afterQty,
        reference: reference || "توريد مباشر",
        supplier: supplier || data.supplier || "",
        note: note || "",
        userName: userName || "مدير المستودع",
        createdAt: serverTimestamp()
      });
      return { beforeQty, afterQty };
    });
  }

  async adjustStock({ itemId, newStock, note, userName }) {
    const target = Number(newStock);
    if (!Number.isFinite(target) || target < 0) {
      throw new Error("الرصيد الجديد غير صالح");
    }

    if (this.mode === "demo") {
      const item = this.demoState.items.find((i) => i.id === itemId);
      if (!item) throw new Error("الصنف غير موجود");
      const beforeQty = Number(item.stockQty ?? item.stock) || 0;
      const diff = target - beforeQty;
      item.stock = target;
      item.stockQty = target;
      item.updatedAt = Date.now();
      this.demoState.movements.unshift({
        id: `MOV-${Date.now()}`,
        type: "ADJUST",
        itemId: item.id,
        sku: item.sku,
        itemName: item.name,
        unit: item.unit,
        qty: diff,
        beforeQty,
        afterQty: target,
        reference: "جرد يدوي",
        note: note || "تسوية رصيد المخزون",
        userName: userName || "مدير المستودع",
        createdAt: Date.now()
      });
      this._emitDemo();
      return;
    }

    const itemRef = doc(db, "items", itemId);
    const movRef = doc(collection(db, "movements"));
    await runTransaction(db, async (tx) => {
      const snap = await tx.get(itemRef);
      if (!snap.exists()) throw new Error("الصنف غير موجود");
      const data = snap.data();
      const beforeQty = Number(data.stockQty ?? data.stock) || 0;
      tx.update(itemRef, { stock: target, stockQty: target, updatedAt: serverTimestamp() });
      tx.set(movRef, {
        type: "ADJUST",
        itemId,
        sku: data.sku || itemId,
        itemName: data.name,
        unit: data.unit,
        qty: target - beforeQty,
        beforeQty,
        afterQty: target,
        reference: "جرد يدوي",
        note: note || "تسوية رصيد المخزون",
        userName: userName || "مدير المستودع",
        createdAt: serverTimestamp()
      });
    });
  }

  // ---------- طلبيات الفروع ----------
  async createOrder({ branchId, branchName, requestedBy, priority, notes, items }) {
    if (!items || items.length === 0) {
      throw new Error("السلة فارغة، أضف صنفاً واحداً على الأقل");
    }

    const orderNumber = this.mode === "demo"
      ? `ORD-${this.demoState.orderSeq++}`
      : `ORD-${String(Date.now()).slice(-4)}`;

    const orderPayload = {
      orderNumber,
      branchId,
      branchName,
      requestedBy: requestedBy || "مسؤول الفرع",
      status: "pending",
      priority: priority || "normal",
      notes: String(notes || "").trim(),
      items: items.map((it) => ({
        itemId: it.itemId,
        sku: it.sku,
        name: it.name,
        unit: it.unit,
        requestedQty: Number(it.qty) || 1,
        approvedQty: Number(it.qty) || 1,
        checked: false
      }))
    };

    if (this.mode === "demo") {
      const newOrder = {
        id: `${orderNumber}-${Date.now()}`,
        ...orderPayload,
        createdAt: Date.now(),
        updatedAt: Date.now()
      };
      this.demoState.orders.unshift(newOrder);
      this._emitDemo();
      return newOrder;
    }

    const docRef = await addDoc(collection(db, "orders"), {
      ...orderPayload,
      createdAt: serverTimestamp(),
      updatedAt: serverTimestamp()
    });
    return { id: docRef.id, ...orderPayload };
  }

  async updateOrderDraft(orderId, { items, status, notes }) {
    if (this.mode === "demo") {
      const ord = this.demoState.orders.find((o) => o.id === orderId);
      if (!ord) throw new Error("الطلبية غير موجودة");
      if (items) ord.items = items;
      if (status) ord.status = status;
      if (notes !== undefined) ord.notes = notes;
      ord.updatedAt = Date.now();
      this._emitDemo();
      return;
    }
    const payload = { updatedAt: serverTimestamp() };
    if (items) payload.items = items;
    if (status) payload.status = status;
    if (notes !== undefined) payload.notes = notes;
    await updateDoc(doc(db, "orders", orderId), payload);
  }

  async cancelOrder(orderId) {
    return this.updateOrderDraft(orderId, { status: "cancelled" });
  }

  // صرف الطلبية وخصم الكميات المعتمدة تلقائياً من المخزون وتسجيل حركات OUT
  async dispatchOrder(orderId, finalItems, userName) {
    if (this.mode === "demo") {
      const ord = this.demoState.orders.find((o) => o.id === orderId);
      if (!ord) throw new Error("الطلبية غير موجودة");
      if (ord.status === "dispatched") throw new Error("تم صرف هذه الطلبية مسبقاً");

      // التحقق من توفر الرصيد قبل أي خصم
      for (const line of finalItems) {
        const qtyToDeduct = Math.max(0, Number(line.approvedQty) || 0);
        if (qtyToDeduct <= 0) continue;
        const item = this.demoState.items.find((i) => i.id === line.itemId);
        if (!item) throw new Error(`الصنف "${line.name}" غير موجود في المخزون`);
        const avail = Number(item.stockQty ?? item.stock) || 0;
        if (qtyToDeduct > avail) {
          throw new Error(`الرصيد غير كافٍ للصنف "${item.name}" — المتاح: ${avail}، المطلوب صرفه: ${qtyToDeduct}`);
        }
      }

      finalItems.forEach((line) => {
        const qtyToDeduct = Math.max(0, Number(line.approvedQty) || 0);
        if (qtyToDeduct <= 0) return;
        const item = this.demoState.items.find((i) => i.id === line.itemId);
        if (!item) return;
        const beforeQty = Number(item.stockQty ?? item.stock) || 0;
        const afterQty = beforeQty - qtyToDeduct;
        item.stock = afterQty;
        item.stockQty = afterQty;
        item.updatedAt = Date.now();
        this.demoState.movements.unshift({
          id: `MOV-${Date.now()}-${Math.floor(Math.random() * 1000)}`,
          type: "OUT",
          itemId: item.id,
          sku: item.sku,
          itemName: item.name,
          unit: item.unit,
          qty: qtyToDeduct,
          beforeQty,
          afterQty,
          reference: ord.orderNumber,
          branchName: ord.branchName,
          note: `صرف طلبية ${ord.branchName}`,
          userName: userName || "مدير المستودع",
          createdAt: Date.now()
        });
      });

      ord.items = finalItems.map((l) => ({ ...l, checked: true }));
      ord.status = "dispatched";
      ord.dispatchedAt = Date.now();
      ord.dispatchedBy = userName || "مدير المستودع";
      ord.updatedAt = Date.now();
      this._emitDemo();
      return;
    }

    const orderRef = doc(db, "orders", orderId);
    await runTransaction(db, async (tx) => {
      const orderSnap = await tx.get(orderRef);
      if (!orderSnap.exists()) throw new Error("الطلبية غير موجودة");
      const ord = orderSnap.data();
      if (ord.status === "dispatched") throw new Error("تم صرف هذه الطلبية مسبقاً");

      // قراءة جميع الأصناف أولاً قبل أي كتابة (متطلب Firestore Transactions)
      const itemRefs = finalItems.map((line) => doc(db, "items", line.itemId));
      const itemSnaps = await Promise.all(itemRefs.map((ref) => tx.get(ref)));

      // التحقق اللحظي من توفر الرصيد لجميع الأصناف قبل أي خصم
      finalItems.forEach((line, idx) => {
        const qtyToDeduct = Math.max(0, Number(line.approvedQty) || 0);
        if (qtyToDeduct <= 0) return;
        const snap = itemSnaps[idx];
        if (!snap.exists()) {
          throw new Error(`الصنف "${line.name}" غير موجود في المخزون`);
        }
        const data = snap.data();
        const avail = Number(data.stockQty ?? data.stock) || 0;
        if (qtyToDeduct > avail) {
          throw new Error(`الرصيد غير كافٍ للصنف "${data.name || line.name}" — المتاح: ${avail}، المطلوب صرفه: ${qtyToDeduct}`);
        }
      });

      finalItems.forEach((line, idx) => {
        const qtyToDeduct = Math.max(0, Number(line.approvedQty) || 0);
        if (qtyToDeduct <= 0) return;
        const snap = itemSnaps[idx];
        const data = snap.data();
        const beforeQty = Number(data.stockQty ?? data.stock) || 0;
        const afterQty = beforeQty - qtyToDeduct;

        tx.update(itemRefs[idx], {
          stock: afterQty,
          stockQty: afterQty,
          updatedAt: serverTimestamp()
        });

        const movRef = doc(collection(db, "movements"));
        tx.set(movRef, {
          type: "OUT",
          itemId: line.itemId,
          sku: data.sku || line.sku || line.itemId,
          itemName: data.name || line.name,
          unit: data.unit || line.unit,
          qty: qtyToDeduct,
          beforeQty,
          afterQty,
          reference: ord.orderNumber || orderId,
          branchName: ord.branchName || "",
          note: `صرف طلبية ${ord.branchName || ""}`,
          userName: userName || "مدير المستودع",
          createdAt: serverTimestamp()
        });
      });

      tx.update(orderRef, {
        items: finalItems.map((l) => ({ ...l, checked: true })),
        status: "dispatched",
        dispatchedAt: serverTimestamp(),
        dispatchedBy: userName || "مدير المستودع",
        updatedAt: serverTimestamp()
      });
    });
  }

  // ---------- الأفرع ----------
  async saveBranch(branchData, isEdit = false) {
    const id = isEdit && branchData.id
      ? branchData.id
      : `branch-${String(branchData.code || Date.now()).toLowerCase().replace(/[^a-z0-9-]/g, "")}`;

    const payload = {
      name: String(branchData.name || "").trim(),
      code: String(branchData.code || "").trim().toUpperCase(),
      city: String(branchData.city || "الرياض").trim(),
      phone: String(branchData.phone || "").trim(),
      manager: String(branchData.manager || "").trim(),
      active: branchData.active !== false
    };

    if (this.mode === "demo") {
      const idx = this.demoState.branches.findIndex((b) => b.id === id);
      if (idx >= 0) {
        this.demoState.branches[idx] = { ...this.demoState.branches[idx], ...payload, id };
      } else {
        this.demoState.branches.push({ ...payload, id });
      }
      this._emitDemo();
      return id;
    }

    await setDoc(doc(db, "branches", id), {
      ...payload,
      updatedAt: serverTimestamp()
    }, { merge: true });
    return id;
  }

  async deleteBranch(branchId) {
    if (this.mode === "demo") {
      this.demoState.branches = this.demoState.branches.filter((b) => b.id !== branchId);
      this._emitDemo();
      return;
    }
    await deleteDoc(doc(db, "branches", branchId));
  }
}
