"""
Smart Inventory Tracking System (SITS)
Full enhanced version: SSE real-time, REST API with API keys,
predictive stockout forecasting, webhook dispatch.
Author : Mutai Kiprop Brian – BSCIT-05-0827/2023, Zetech University
"""

import os, json, shutil, queue, threading, secrets, csv
from io import StringIO
from datetime import datetime, timedelta
from functools import wraps

from flask import (Flask, render_template, request, redirect, url_for,
                   session, jsonify, g, Response, flash)
from flask_sqlalchemy import SQLAlchemy
from flask_bcrypt import Bcrypt

try:
    import numpy as np
    from sklearn.linear_model import LinearRegression
    SKLEARN_AVAILABLE = True
except ImportError:
    SKLEARN_AVAILABLE = False

# ── App setup ──────────────────────────────────────────────────────────────
BASE_DIR   = os.path.abspath(os.path.dirname(__file__))
DB_PATH    = os.path.join(BASE_DIR, "instance", "sits.db")
BACKUP_DIR = os.path.join(BASE_DIR, "instance", "backups")
os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
os.makedirs(BACKUP_DIR, exist_ok=True)

app = Flask(__name__)
app.secret_key = os.environ.get("SITS_SECRET", "sits-dev-secret-change-in-prod-2024")
app.config["SQLALCHEMY_DATABASE_URI"]        = f"sqlite:///{DB_PATH}"
app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
app.config["SQLALCHEMY_ENGINE_OPTIONS"]      = {
    "connect_args": {"check_same_thread": False}
}

db     = SQLAlchemy(app)
bcrypt = Bcrypt(app)

# ── SSE client registry ────────────────────────────────────────────────────
_sse_clients: list = []
_sse_lock = threading.Lock()

def push_event(data: dict):
    msg = f"data: {json.dumps(data)}\n\n"
    with _sse_lock:
        dead = []
        for q in _sse_clients:
            try:
                q.put_nowait(msg)
            except queue.Full:
                dead.append(q)
        for q in dead:
            _sse_clients.remove(q)

# ── Models ─────────────────────────────────────────────────────────────────
class User(db.Model):
    __tablename__ = "users"
    id            = db.Column(db.Integer, primary_key=True)
    name          = db.Column(db.String(100), nullable=False)
    email         = db.Column(db.String(120), unique=True, nullable=False)
    password_hash = db.Column(db.String(200), nullable=False)
    role          = db.Column(db.String(20), default="staff")
    api_key       = db.Column(db.String(64), unique=True, nullable=True)
    is_active     = db.Column(db.Boolean, default=True)
    created_at    = db.Column(db.DateTime, default=datetime.utcnow)
    transactions  = db.relationship("Transaction", backref="user", lazy=True)

    def set_password(self, pw):
        self.password_hash = bcrypt.generate_password_hash(pw).decode()
    def check_password(self, pw):
        return bcrypt.check_password_hash(self.password_hash, pw)
    def generate_api_key(self):
        self.api_key = secrets.token_hex(32)
        return self.api_key


class Category(db.Model):
    __tablename__ = "categories"
    id          = db.Column(db.Integer, primary_key=True)
    name        = db.Column(db.String(100), unique=True, nullable=False)
    description = db.Column(db.Text, default="")
    products    = db.relationship("Product", backref="category", lazy=True)


class Product(db.Model):
    __tablename__ = "products"
    id           = db.Column(db.Integer, primary_key=True)
    sku          = db.Column(db.String(50), unique=True, nullable=False)
    name         = db.Column(db.String(200), nullable=False)
    category_id  = db.Column(db.Integer, db.ForeignKey("categories.id"), nullable=True)
    quantity     = db.Column(db.Integer, default=0)
    unit_price   = db.Column(db.Float, default=0.0)
    threshold    = db.Column(db.Integer, default=10)
    supplier     = db.Column(db.String(200), default="")
    is_active    = db.Column(db.Boolean, default=True)
    created_at   = db.Column(db.DateTime, default=datetime.utcnow)
    transactions = db.relationship("Transaction", backref="product", lazy=True)

    @property
    def is_low_stock(self): return self.quantity <= self.threshold
    @property
    def total_value(self):  return round(self.quantity * self.unit_price, 2)


class Transaction(db.Model):
    __tablename__   = "transactions"
    id              = db.Column(db.Integer, primary_key=True)
    product_id      = db.Column(db.Integer, db.ForeignKey("products.id"), nullable=False)
    user_id         = db.Column(db.Integer, db.ForeignKey("users.id"), nullable=False)
    action          = db.Column(db.String(50), nullable=False)
    quantity_change = db.Column(db.Integer, default=0)
    quantity_before = db.Column(db.Integer, default=0)
    quantity_after  = db.Column(db.Integer, default=0)
    notes           = db.Column(db.Text, default="")
    timestamp       = db.Column(db.DateTime, default=datetime.utcnow)


class WebhookEndpoint(db.Model):
    __tablename__ = "webhooks"
    id         = db.Column(db.Integer, primary_key=True)
    url        = db.Column(db.String(500), nullable=False)
    event_type = db.Column(db.String(50), default="all")
    is_active  = db.Column(db.Boolean, default=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

# ── Helpers ────────────────────────────────────────────────────────────────
def backup_db():
    if not os.path.exists(DB_PATH):
        return
    ts  = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    dst = os.path.join(BACKUP_DIR, f"sits_{ts}.db")
    shutil.copy2(DB_PATH, dst)
    backups = sorted(
        [f for f in os.listdir(BACKUP_DIR) if f.endswith(".db")],
        reverse=True
    )
    for old in backups[20:]:
        os.remove(os.path.join(BACKUP_DIR, old))

def gen_sku() -> str:
    count = Product.query.count() + 1
    return f"SKU-{count:04d}"

def log_txn(product, user_id, action, qty_before, qty_after, notes=""):
    t = Transaction(
        product_id      = product.id,
        user_id         = user_id,
        action          = action,
        quantity_change = qty_after - qty_before,
        quantity_before = qty_before,
        quantity_after  = qty_after,
        notes           = notes,
    )
    db.session.add(t)

def dispatch_webhooks(event_type: str, payload: dict):
    import requests as req
    hooks = WebhookEndpoint.query.filter(
        WebhookEndpoint.is_active == True,
        WebhookEndpoint.event_type.in_(["all", event_type])
    ).all()
    def _send():
        for h in hooks:
            try: req.post(h.url, json=payload, timeout=5)
            except Exception: pass
    if hooks:
        threading.Thread(target=_send, daemon=True).start()

def get_summary():
    products  = Product.query.filter_by(is_active=True).all()
    total_val = sum(p.total_value for p in products)
    low_count = sum(1 for p in products if p.is_low_stock)
    cat_count = Category.query.count()
    cat_data  = {}
    for p in products:
        label = p.category.name if p.category else "Uncategorised"
        cat_data[label] = round(cat_data.get(label, 0) + p.total_value, 2)
    top10 = sorted(products, key=lambda x: x.quantity, reverse=True)[:10]
    return {
        "total_products":   len(products),
        "total_value":      round(total_val, 2),
        "low_stock_count":  low_count,
        "category_count":   cat_count,
        "category_chart":   {"labels": list(cat_data.keys()), "values": list(cat_data.values())},
        "top10":            [{"name": p.name, "qty": p.quantity} for p in top10],
    }

# ── Decorators ────────────────────────────────────────────────────────────
def login_required(f):
    @wraps(f)
    def d(*a, **kw):
        if "user_id" not in session:
            return redirect(url_for("login"))
        return f(*a, **kw)
    return d

def admin_required(f):
    @wraps(f)
    def d(*a, **kw):
        if session.get("role") != "admin":
            return jsonify({"error": "Admin access required"}), 403
        return f(*a, **kw)
    return d

def api_key_required(f):
    @wraps(f)
    def d(*a, **kw):
        key  = request.headers.get("X-API-Key", "").strip()
        if not key:
            return jsonify({"error": "Missing X-API-Key header"}), 401
        user = User.query.filter_by(api_key=key, is_active=True).first()
        if not user:
            return jsonify({"error": "Invalid or revoked API key"}), 401
        g.api_user = user
        return f(*a, **kw)
    return d

# ── Page routes ───────────────────────────────────────────────────────────
@app.route("/")
def index():
    return redirect(url_for("dashboard") if "user_id" in session else url_for("login"))

@app.route("/login", methods=["GET","POST"])
def login():
    if request.method == "POST":
        email = request.form.get("email","").strip().lower()
        pw    = request.form.get("password","")
        user  = User.query.filter_by(email=email, is_active=True).first()
        if user and user.check_password(pw):
            session.update({"user_id": user.id, "role": user.role, "name": user.name})
            return redirect(url_for("dashboard"))
        flash("Invalid email or password.", "danger")
    return render_template("login.html")

@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))

@app.route("/register", methods=["GET","POST"])
def register():
    if request.method == "POST":
        name  = request.form.get("name","").strip()
        email = request.form.get("email","").strip().lower()
        pw    = request.form.get("password","")
        role  = request.form.get("role","staff")
        if User.query.filter_by(email=email).first():
            flash("Email already registered.", "warning")
            return render_template("register.html")
        u = User(name=name, email=email, role=role)
        u.set_password(pw)
        db.session.add(u)
        db.session.commit()
        flash("Account created. Please log in.", "success")
        return redirect(url_for("login"))
    return render_template("register.html")

@app.route("/dashboard")
@login_required
def dashboard():
    summary   = get_summary()
    low_prods = Product.query.filter(
        Product.is_active == True,
        Product.quantity  <= Product.threshold
    ).order_by(Product.quantity).all()
    recent = Transaction.query.order_by(Transaction.timestamp.desc()).limit(15).all()
    return render_template("dashboard.html",
                           summary=summary, low_products=low_prods, recent=recent)

@app.route("/inventory")
@login_required
def inventory():
    cats     = Category.query.order_by(Category.name).all()
    products = Product.query.filter_by(is_active=True).order_by(Product.name).all()
    return render_template("inventory.html", products=products, categories=cats)

@app.route("/logs")
@login_required
def logs():
    page   = request.args.get("page", 1, type=int)
    search = request.args.get("search", "")
    action = request.args.get("action", "")
    q = Transaction.query.order_by(Transaction.timestamp.desc())
    if action: q = q.filter(Transaction.action == action)
    if search: q = q.join(Product).filter(Product.name.ilike(f"%{search}%"))
    paginated = q.paginate(page=page, per_page=25, error_out=False)
    return render_template("logs.html", transactions=paginated,
                           search=search, action=action)

@app.route("/forecast")
@login_required
def forecast_page():
    return render_template("forecast.html")

@app.route("/api_keys")
@login_required
def api_keys_page():
    if session.get("role") != "admin":
        flash("Admin access required.", "danger")
        return redirect(url_for("dashboard"))
    users = User.query.filter_by(is_active=True).order_by(User.name).all()
    webhooks = WebhookEndpoint.query.order_by(WebhookEndpoint.id).all()
    return render_template("api_keys.html", users=users, webhooks=webhooks)

# ── Browser JSON API ──────────────────────────────────────────────────────
@app.route("/api/summary")
@login_required
def api_summary():
    return jsonify(get_summary())

@app.route("/api/categories")
@login_required
def api_categories():
    return jsonify([{"id": c.id, "name": c.name}
                    for c in Category.query.order_by(Category.name)])

@app.route("/api/get_item/<int:pid>")
@login_required
def api_get_item(pid):
    p = Product.query.get_or_404(pid)
    return jsonify({"id": p.id, "sku": p.sku, "name": p.name,
                    "category_id": p.category_id, "quantity": p.quantity,
                    "unit_price": p.unit_price, "threshold": p.threshold,
                    "supplier": p.supplier})

@app.route("/api/add_item", methods=["POST"])
@login_required
def api_add_item():
    data = request.get_json() or {}
    name = data.get("name","").strip()
    if not name: return jsonify({"error": "Product name is required"}), 400
    try:
        price = float(data.get("unit_price", 0))
        qty   = int(data.get("quantity", 0))
        thr   = int(data.get("threshold", 10))
    except (ValueError, TypeError):
        return jsonify({"error": "Invalid numeric value"}), 400
    if price < 0 or qty < 0 or thr < 0:
        return jsonify({"error": "Values cannot be negative"}), 400
    backup_db()
    p = Product(sku=gen_sku(), name=name, category_id=data.get("category_id") or None,
                quantity=qty, unit_price=price, threshold=thr,
                supplier=data.get("supplier","").strip())
    db.session.add(p)
    db.session.flush()
    log_txn(p, session["user_id"], "add", 0, qty, "Product created")
    db.session.commit()
    push_event({"type":"stock_update","product_id":p.id,"quantity":p.quantity,"sku":p.sku})
    return jsonify({"success": True, "sku": p.sku})

@app.route("/api/adjust_stock", methods=["POST"])
@login_required
def api_adjust_stock():
    data = request.get_json() or {}
    p    = Product.query.filter_by(id=data.get("product_id"), is_active=True).first()
    if not p: return jsonify({"error": "Product not found"}), 404
    try:
        qty = int(data.get("quantity", 0))
    except (ValueError, TypeError):
        return jsonify({"error": "Invalid quantity"}), 400
    if qty <= 0: return jsonify({"error": "Quantity must be positive"}), 400
    direction = data.get("direction", "in")
    before    = p.quantity
    if direction == "out":
        if qty > p.quantity:
            return jsonify({"error": f"Insufficient stock. Available: {p.quantity}"}), 400
        p.quantity -= qty
        action = "stock_out"
    else:
        p.quantity += qty
        action = "stock_in"
    backup_db()
    log_txn(p, session["user_id"], action, before, p.quantity, data.get("notes",""))
    db.session.commit()
    push_event({"type":"stock_update","product_id":p.id,
                "quantity":p.quantity,"low_stock":p.is_low_stock})
    if p.is_low_stock:
        push_event({"type":"low_stock_alert","product_id":p.id,
                    "name":p.name,"quantity":p.quantity,"threshold":p.threshold})
        dispatch_webhooks("low_stock", {"event":"low_stock","sku":p.sku,
                                        "quantity":p.quantity,"threshold":p.threshold})
    dispatch_webhooks(action, {"event":action,"sku":p.sku,
                               "quantity_change":qty,"new_quantity":p.quantity})
    return jsonify({"success":True,"new_quantity":p.quantity,"low_stock":p.is_low_stock})

@app.route("/api/edit_item", methods=["POST"])
@login_required
def api_edit_item():
    data = request.get_json() or {}
    p = Product.query.filter_by(id=data.get("product_id"), is_active=True).first()
    if not p: return jsonify({"error": "Product not found"}), 404
    try:
        price = float(data.get("unit_price", p.unit_price))
        thr   = int(data.get("threshold", p.threshold))
    except (ValueError, TypeError):
        return jsonify({"error": "Invalid numeric value"}), 400
    backup_db()
    p.name        = data.get("name", p.name).strip() or p.name
    p.unit_price  = price
    p.threshold   = thr
    p.category_id = data.get("category_id") or p.category_id
    p.supplier    = data.get("supplier", p.supplier).strip()
    log_txn(p, session["user_id"], "edit", p.quantity, p.quantity, "Product details updated")
    db.session.commit()
    return jsonify({"success": True})

@app.route("/api/delete_item", methods=["POST"])
@login_required
@admin_required
def api_delete_item():
    data = request.get_json() or {}
    p = Product.query.filter_by(id=data.get("product_id"), is_active=True).first()
    if not p: return jsonify({"error": "Product not found"}), 404
    backup_db()
    p.is_active = False
    log_txn(p, session["user_id"], "delete", p.quantity, p.quantity, "Product removed")
    db.session.commit()
    push_event({"type":"product_deleted","product_id":p.id})
    return jsonify({"success": True})

@app.route("/api/export")
@login_required
def api_export():
    fmt   = request.args.get("format","json")
    prods = Product.query.filter_by(is_active=True).order_by(Product.name).all()
    data  = [{"sku":p.sku,"name":p.name,
               "category":p.category.name if p.category else "",
               "quantity":p.quantity,"unit_price":p.unit_price,
               "total_value":p.total_value,"threshold":p.threshold,
               "supplier":p.supplier,"low_stock":p.is_low_stock} for p in prods]
    if fmt == "csv":
        si = StringIO()
        if data:
            w = csv.DictWriter(si, fieldnames=data[0].keys())
            w.writeheader(); w.writerows(data)
        return Response(si.getvalue(), mimetype="text/csv",
                        headers={"Content-Disposition":"attachment;filename=inventory.csv"})
    return jsonify(data)

@app.route("/api/low_stock")
@login_required
def api_low_stock():
    prods = Product.query.filter(
        Product.is_active == True,
        Product.quantity  <= Product.threshold
    ).order_by(Product.quantity).all()
    return jsonify([{"id":p.id,"sku":p.sku,"name":p.name,
                     "quantity":p.quantity,"threshold":p.threshold} for p in prods])

# ── SSE ───────────────────────────────────────────────────────────────────
@app.route("/api/stream")
@login_required
def sse_stream():
    def gen():
        q = queue.Queue(maxsize=30)
        with _sse_lock: _sse_clients.append(q)
        try:
            while True:
                try:
                    yield q.get(timeout=25)
                except queue.Empty:
                    yield "data: {\"type\":\"ping\"}\n\n"
        finally:
            with _sse_lock:
                if q in _sse_clients: _sse_clients.remove(q)
    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no",
                             "Connection":"keep-alive"})

# ── Forecast ──────────────────────────────────────────────────────────────
@app.route("/api/forecast")
@login_required
def api_forecast():
    products = Product.query.filter_by(is_active=True).all()
    results  = []
    cutoff   = datetime.utcnow() - timedelta(days=60)

    for p in products:
        txns = (Transaction.query
                .filter(Transaction.product_id == p.id,
                        Transaction.action == "stock_out",
                        Transaction.timestamp >= cutoff)
                .order_by(Transaction.timestamp).all())

        if SKLEARN_AVAILABLE and len(txns) >= 3:
            t0  = txns[0].timestamp
            X   = np.array([(t.timestamp - t0).total_seconds() / 86400
                             for t in txns]).reshape(-1, 1)
            y   = np.array([abs(t.quantity_change) for t in txns])
            mdl = LinearRegression().fit(X, y)
            daily      = max(float(mdl.coef_[0] + mdl.intercept_ / max(X[-1][0], 1)), 0.01)
            confidence = "high" if len(txns) >= 10 else "medium"
        elif txns:
            span  = max((txns[-1].timestamp - txns[0].timestamp).days, 1)
            daily = sum(abs(t.quantity_change) for t in txns) / span
            confidence = "low"
        else:
            daily = 0; confidence = "insufficient data"

        if daily > 0:
            days_left    = round(p.quantity / daily)
            reorder_date = (datetime.utcnow() + timedelta(days=days_left)).strftime("%Y-%m-%d")
        else:
            days_left = None; reorder_date = None

        urgency = ("critical" if days_left is not None and days_left <= 7 else
                   "warning"  if days_left is not None and days_left <= 14 else
                   "ok"       if days_left is not None else "no data")

        results.append({
            "id":                p.id,
            "sku":               p.sku,
            "name":              p.name,
            "current_qty":       p.quantity,
            "threshold":         p.threshold,
            "daily_consumption": round(daily, 2),
            "days_to_stockout":  days_left,
            "reorder_date":      reorder_date,
            "confidence":        confidence,
            "urgency":           urgency,
            "low_stock":         p.is_low_stock,
            "data_points":       len(txns),
        })

    results.sort(key=lambda x: (x["days_to_stockout"] is None, x["days_to_stockout"] or 9999))
    return jsonify(results)

# ── Public REST API v1 ────────────────────────────────────────────────────
@app.route("/api/v1/products", methods=["GET"])
@api_key_required
def v1_products():
    prods = Product.query.filter_by(is_active=True).all()
    return jsonify([{"sku":p.sku,"name":p.name,
                     "category":p.category.name if p.category else None,
                     "quantity":p.quantity,"unit_price":p.unit_price,
                     "total_value":p.total_value,"threshold":p.threshold,
                     "low_stock":p.is_low_stock,"supplier":p.supplier} for p in prods])

@app.route("/api/v1/products/<sku>", methods=["GET"])
@api_key_required
def v1_product_detail(sku):
    p = Product.query.filter_by(sku=sku.upper(), is_active=True).first()
    if not p: return jsonify({"error": "Product not found"}), 404
    return jsonify({"sku":p.sku,"name":p.name,"quantity":p.quantity,
                    "unit_price":p.unit_price,"threshold":p.threshold,
                    "supplier":p.supplier,"low_stock":p.is_low_stock})

@app.route("/api/v1/stock_adjustment", methods=["POST"])
@api_key_required
def v1_stock_adjustment():
    data = request.get_json() or {}
    sku  = data.get("sku","").upper()
    p    = Product.query.filter_by(sku=sku, is_active=True).first()
    if not p: return jsonify({"error": f"Product {sku} not found"}), 404
    try:
        qty = int(data.get("quantity", 0))
    except (ValueError, TypeError):
        return jsonify({"error": "Invalid quantity"}), 400
    if qty <= 0: return jsonify({"error": "Quantity must be positive"}), 400
    direction = data.get("direction","in")
    before    = p.quantity
    if direction == "out":
        if qty > p.quantity:
            return jsonify({"error": f"Insufficient stock ({p.quantity} available)"}), 400
        p.quantity -= qty; action = "stock_out"
    else:
        p.quantity += qty; action = "stock_in"
    backup_db()
    log_txn(p, g.api_user.id, action, before, p.quantity,
            f"API: {data.get('notes','')}")
    db.session.commit()
    push_event({"type":"stock_update","product_id":p.id,"quantity":p.quantity})
    if p.is_low_stock:
        dispatch_webhooks("low_stock",{"event":"low_stock","sku":p.sku,
                                       "quantity":p.quantity,"threshold":p.threshold})
    return jsonify({"success":True,"sku":p.sku,
                    "new_quantity":p.quantity,"low_stock":p.is_low_stock})

@app.route("/api/v1/low_stock", methods=["GET"])
@api_key_required
def v1_low_stock():
    prods = Product.query.filter(Product.is_active==True,
                                  Product.quantity<=Product.threshold).all()
    return jsonify([{"sku":p.sku,"name":p.name,
                     "quantity":p.quantity,"threshold":p.threshold} for p in prods])

@app.route("/api/v1/forecast", methods=["GET"])
@api_key_required
def v1_forecast():
    session["user_id"] = g.api_user.id
    return api_forecast()

# ── API key management ────────────────────────────────────────────────────
@app.route("/api/generate_key", methods=["POST"])
@login_required
@admin_required
def api_generate_key():
    uid  = (request.get_json() or {}).get("user_id")
    user = User.query.get_or_404(uid)
    key  = user.generate_api_key()
    db.session.commit()
    return jsonify({"success": True, "api_key": key})

@app.route("/api/revoke_key", methods=["POST"])
@login_required
@admin_required
def api_revoke_key():
    uid  = (request.get_json() or {}).get("user_id")
    user = User.query.get_or_404(uid)
    user.api_key = None
    db.session.commit()
    return jsonify({"success": True})

@app.route("/api/webhooks", methods=["GET"])
@login_required
@admin_required
def api_list_webhooks():
    return jsonify([{"id":h.id,"url":h.url,"event_type":h.event_type,"is_active":h.is_active}
                    for h in WebhookEndpoint.query.all()])

@app.route("/api/webhooks", methods=["POST"])
@login_required
@admin_required
def api_add_webhook():
    data = request.get_json() or {}
    url  = data.get("url","").strip()
    if not url: return jsonify({"error": "URL required"}), 400
    h = WebhookEndpoint(url=url, event_type=data.get("event_type","all"))
    db.session.add(h); db.session.commit()
    return jsonify({"success": True, "id": h.id})

@app.route("/api/webhooks/<int:hid>", methods=["DELETE"])
@login_required
@admin_required
def api_delete_webhook(hid):
    h = WebhookEndpoint.query.get_or_404(hid)
    db.session.delete(h); db.session.commit()
    return jsonify({"success": True})

# ── DB init ───────────────────────────────────────────────────────────────
def seed_db():
    if User.query.first(): return
    cats = ["Electronics","Stationery","Cleaning Supplies","Food & Beverages","Hardware"]
    cat_objs = []
    for c in cats:
        obj = Category(name=c); db.session.add(obj); cat_objs.append(obj)
    db.session.flush()

    admin = User(name="System Admin", email="admin@sits.local", role="admin")
    admin.set_password("admin123"); admin.generate_api_key(); db.session.add(admin)
    staff = User(name="Jane Staff", email="staff@sits.local", role="staff")
    staff.set_password("staff123"); db.session.add(staff)
    db.session.flush()

    samples = [
        ("HP LaserJet Toner",      0, 3,  8500, 2),
        ("A4 Printing Paper (Ream)",1,50,  550,10),
        ("Ballpoint Pens (Box)",    1,30,  320, 5),
        ("Staples Box",             1,20,  180, 5),
        ("Dettol Disinfectant 5L",  2, 8, 1200, 3),
        ("Tissue Paper Rolls",      2,25,  450, 5),
        ("Bottled Water (Crate)",   3,15,  800, 4),
        ("USB Flash Drive 32GB",    0,12,  750, 3),
        ("HDMI Cable 2m",           0, 7,  650, 2),
        ("Broom & Dustpan Set",     2, 6,  380, 2),
        ("Correction Fluid",        1,18,   95, 5),
        ("Extension Cable 4-Way",   0, 4, 1100, 2),
    ]
    for i, (name,cat_i,qty,price,thr) in enumerate(samples, 1):
        p = Product(sku=f"SKU-{i:04d}", name=name,
                    category_id=cat_objs[cat_i].id,
                    quantity=qty, unit_price=price, threshold=thr,
                    supplier="Default Supplier")
        db.session.add(p); db.session.flush()
        log_txn(p, admin.id, "add", 0, qty, "Initial stock")

    # seed a few stock-out transactions so forecast has data
    prods = Product.query.all()
    for p in prods[:6]:
        for d in [45,30,20,10,5]:
            if p.quantity >= 2:
                t = Transaction(
                    product_id=p.id, user_id=admin.id, action="stock_out",
                    quantity_change=-2, quantity_before=p.quantity,
                    quantity_after=p.quantity-2, notes="Seeded usage",
                    timestamp=datetime.utcnow()-timedelta(days=d)
                )
                db.session.add(t); p.quantity = max(p.quantity-2, 0)
    db.session.commit()
    print("✅  Seeded – admin@sits.local / admin123  |  staff@sits.local / staff123")

def enable_wal():
    with db.engine.connect() as conn:
        conn.execute(db.text("PRAGMA journal_mode=WAL"))
        conn.execute(db.text("PRAGMA foreign_keys=ON"))

if __name__ == "__main__":
    with app.app_context():
        db.create_all(); enable_wal(); seed_db()
    try:
        from waitress import serve
        print("🚀  SITS on http://0.0.0.0:5000")
        serve(app, host="0.0.0.0", port=5000, threads=8)
    except ImportError:
        print("⚠️   Waitress not found – using Flask dev server")
        app.run(host="0.0.0.0", port=5000, debug=True, threaded=True)
