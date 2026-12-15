"""WonderWatches shop. Checkout sends one Kafka event per cart item to 'orders'."""
import csv, json, os, secrets
from datetime import datetime
from pathlib import Path

from flask import Flask, abort, flash, redirect, render_template, request, session, url_for
from kafka import KafkaProducer
from kafka.errors import KafkaError

DATA = Path(__file__).resolve().parent.parent / "data"
RAW, CSV_FILE = DATA / "raw" / "orders.jsonl", DATA / "processed" / "cleaned_orders.csv"
REPORT, MESSAGES = DATA / "reports" / "sales_summary.txt", DATA / "messages.jsonl"

# id: (name, category, price in rupees, dial colour)
WATCHES = {
    "m1": ("Voyager Chrono", "male", 4999, "#1d3b5c"),
    "m2": ("Ridge Field", "male", 3499, "#3f4a36"),
    "m3": ("Harbour Diver", "male", 6499, "#0e5a63"),
    "f1": ("Aurora Slim", "female", 3999, "#8a4f6d"),
    "f2": ("Pearl Petite", "female", 4499, "#b9b4c7"),
    "f3": ("Luna Mesh", "female", 2999, "#2d2a4a"),
    "k1": ("Rocket Junior", "kids", 999, "#d9482b"),
    "k2": ("Ocean Buddy", "kids", 899, "#1f7ac2"),
    "k3": ("Sunny Learner", "kids", 799, "#e3a500"),
}

app = Flask(__name__)
app.secret_key = secrets.token_hex(16)
producer = None


def read_jsonl(path):
    rows = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
    return rows


def cart_items():
    return [(i, WATCHES[i], q) for i, q in session.get("cart", {}).items() if i in WATCHES]


@app.context_processor
def cart_count():
    return {"count": sum(session.get("cart", {}).values())}


@app.get("/")
def home():
    return render_template("home.html")


@app.get("/products")
def products():
    category = request.args.get("category", "")
    shown = {i: w for i, w in WATCHES.items() if category in ("", w[1])}
    return render_template("products.html", watches=shown, category=category)


@app.post("/cart/<watch_id>/<action>")
def change_cart(watch_id, action):
    if watch_id not in WATCHES or action not in ("add", "remove"):
        abort(404)
    cart = session.get("cart", {})
    if action == "add":
        cart[watch_id] = min(cart.get(watch_id, 0) + 1, 10)
        flash(f"{WATCHES[watch_id][0]} added to cart.")
    else:
        cart.pop(watch_id, None)
    session["cart"] = cart
    return redirect(request.referrer or url_for("cart"))


@app.route("/cart", methods=["GET", "POST"])
def cart():
    global producer
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        if not name or not cart_items():
            flash("Enter your name and add at least one watch.")
            return redirect(url_for("cart"))
        tracking = session.get("pending") or "WW" + secrets.token_hex(4).upper()
        session["pending"] = tracking
        try:
            producer = producer or KafkaProducer(
                bootstrap_servers="localhost:9092", acks="all",
                value_serializer=lambda v: json.dumps(v).encode("utf-8"))
            for watch_id, (watch, category, price, _), qty in cart_items():
                producer.send("orders", {
                    "order_id": f"{tracking}-{watch_id}", "tracking_id": tracking,
                    "customer_name": name, "product_name": watch,
                    "category": category, "quantity": qty, "amount": price * qty,
                    "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"),
                }).get(timeout=10)
                session["cart"].pop(watch_id)      # sent items leave the cart
                session.modified = True
        except KafkaError:
            flash("We couldn't place the whole order. Check that Kafka is running, then try again.")
            return redirect(url_for("cart"))
        session.pop("pending")
        flash(f"Order placed. Your tracking ID is {tracking}.")
        return redirect(url_for("track", id=tracking))
    total = sum(w[2] * q for _, w, q in cart_items())
    return render_template("cart.html", items=cart_items(), total=total)


@app.get("/track")
def track():
    tracking = request.args.get("id", "").strip().upper()
    done = set()
    if CSV_FILE.exists():
        with CSV_FILE.open(newline="", encoding="utf-8") as file:
            done = {row["order_id"] for row in csv.DictReader(file)}
    orders = [(o, "Processed" if o["order_id"] in done else "Received")
              for o in read_jsonl(RAW) if tracking and o.get("tracking_id") == tracking]
    return render_template("track.html", tracking=tracking, orders=orders)


@app.route("/<any(contact, feedback):kind>", methods=["GET", "POST"])
def message(kind):
    if request.method == "POST":
        name = request.form.get("name", "").strip()[:80]
        text = request.form.get("text", "").strip()[:1000]
        if name and text:
            DATA.mkdir(exist_ok=True)
            with MESSAGES.open("a", encoding="utf-8") as file:
                file.write(json.dumps({"kind": kind, "name": name, "text": text}) + "\n")
            flash("Thanks, your message was saved.")
        else:
            flash("Fill in both your name and message.")
        return redirect(url_for("message", kind=kind))
    return render_template("message.html", kind=kind)


@app.get("/about")
def about():
    return render_template("about.html")


@app.route("/admin", methods=["GET", "POST"])
def admin():
    password = os.environ.get("ADMIN_PASSWORD")
    if request.method == "POST":
        typed = request.form.get("password", "")
        if password and secrets.compare_digest(typed.encode(), password.encode()):
            session["admin"] = True
        else:
            flash("Wrong password, or ADMIN_PASSWORD is not set.")
        return redirect(url_for("admin"))
    if not session.get("admin"):
        return render_template("admin.html", logged_in=False)
    orders = read_jsonl(RAW)
    by_category = {c: sum(o["amount"] for o in orders if o.get("category") == c)
                   for c in ("male", "female", "kids")}
    return render_template(
        "admin.html", logged_in=True, orders=orders[::-1][:20], count=len(orders),
        revenue=sum(o["amount"] for o in orders if o["amount"] > 0),
        by_category=by_category, messages=read_jsonl(MESSAGES)[::-1],
        report=REPORT.read_text(encoding="utf-8") if REPORT.exists() else "Run the Airflow DAG to create the report.")


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000)
