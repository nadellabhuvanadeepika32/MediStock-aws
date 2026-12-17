import hmac
import logging
import os
import re
import secrets
from datetime import date, datetime, timezone
from decimal import Decimal
from functools import wraps

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from flask import (
    Flask,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Configuration (via environment variables — never hardcode AWS credentials)
# ---------------------------------------------------------------------------
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = (
    os.environ.get("DYNAMODB_USERS_TABLE", "MediStockUsers").strip()
    or "MediStockUsers"
)
MEDICINES_TABLE_NAME = (
    os.environ.get("DYNAMODB_MEDICINES_TABLE", "MediStockMedicines").strip()
    or "MediStockMedicines"
)
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

app = Flask(__name__)

_configured_secret = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _configured_secret:
    logging.warning(
        "FLASK_SECRET_KEY is not set; using an ephemeral key. "
        "Set FLASK_SECRET_KEY in production so sessions persist."
    )
    _configured_secret = secrets.token_hex(32)

app.secret_key = _configured_secret
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

# Lazy-initialized AWS clients so importing app.py does not fail before env setup
_dynamodb_resource = None
_sns_client = None

USERNAME_PATTERN = re.compile(r"^[a-z0-9_-]{3,30}$")
MEDICINE_ID_PATTERN = re.compile(r"^[A-Z0-9_-]{2,32}$")
ALLOWED_ROLES = {"admin", "staff"}
ALLOWED_CATEGORIES = [
    "Analgesic",
    "Antibiotic",
    "Antidiabetic",
    "Cardiovascular",
    "IV Fluid",
    "Vaccine",
    "Other",
]

SAMPLE_MEDICINES = [
    {
        "medicine_id": "MED-101",
        "name": "Paracetamol 500mg",
        "category": "Analgesic",
        "batch_number": "BATCH-2026-A1",
        "expiry_date": "2027-08-15",
        "quantity": 120,
        "threshold": 50,
        "unit": "tablets",
    },
    {
        "medicine_id": "MED-102",
        "name": "Amoxicillin 250mg",
        "category": "Antibiotic",
        "batch_number": "BATCH-2026-B4",
        "expiry_date": "2027-03-30",
        "quantity": 65,
        "threshold": 40,
        "unit": "capsules",
    },
    {
        "medicine_id": "MED-103",
        "name": "Insulin Glargine 100U/mL",
        "category": "Antidiabetic",
        "batch_number": "BATCH-2026-C2",
        "expiry_date": "2027-01-20",
        "quantity": 8,
        "threshold": 15,
        "unit": "pens",
    },
    {
        "medicine_id": "MED-104",
        "name": "Normal Saline 0.9% 500mL",
        "category": "IV Fluid",
        "batch_number": "BATCH-2025-D9",
        "expiry_date": "2026-12-30",
        "quantity": 45,
        "threshold": 25,
        "unit": "bags",
    },
    {
        "medicine_id": "MED-105",
        "name": "Atorvastatin 20mg",
        "category": "Cardiovascular",
        "batch_number": "BATCH-2026-E3",
        "expiry_date": "2028-05-10",
        "quantity": 90,
        "threshold": 30,
        "unit": "tablets",
    },
]


# ---------------------------------------------------------------------------
# AWS Helpers
# ---------------------------------------------------------------------------
def get_dynamodb():
    """Return a cached boto3 DynamoDB resource."""
    global _dynamodb_resource
    if _dynamodb_resource is None:
        _dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
    return _dynamodb_resource


def get_users_table():
    """Return the DynamoDB Table object for user accounts."""
    return get_dynamodb().Table(USERS_TABLE_NAME)


def get_medicines_table():
    """Return the DynamoDB Table object for medicine inventory."""
    return get_dynamodb().Table(MEDICINES_TABLE_NAME)


def get_sns_client():
    """Return a cached boto3 SNS client."""
    global _sns_client
    if _sns_client is None:
        _sns_client = boto3.client("sns", region_name=AWS_REGION)
    return _sns_client


def scan_all_items(table):
    """Scan all items from a DynamoDB table, handling pagination."""
    items = []
    response = table.scan()
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        items.extend(response.get("Items", []))
    return items


def utc_now_iso():
    """Return the current UTC timestamp as an ISO-8601 string."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def send_low_stock_alert(medicine):
    """Publish a low-stock notification to the shared Amazon SNS topic.

    Returns (sent: bool, detail_message: str).
    Only non-private medicine inventory fields are included in the message.
    """
    if not SNS_TOPIC_ARN:
        return (
            False,
            "SNS_TOPIC_ARN is not configured, so no email alert was sent.",
        )

    subject = (
        f"[MediStock Alert] Low Stock: "
        f"{medicine['name']} ({medicine['medicine_id']})"
    )[:95]

    message = (
        "MediStock Automated Low-Stock Notification\n"
        "-----------------------------------------\n"
        f"Medicine ID   : {medicine['medicine_id']}\n"
        f"Medicine Name : {medicine['name']}\n"
        f"Category      : {medicine['category']}\n"
        f"Batch Number  : {medicine['batch_number']}\n"
        f"Current Stock : {medicine['quantity']} {medicine['unit']}\n"
        f"Min Threshold : {medicine['threshold']} {medicine['unit']}\n"
        f"Expiry Date   : {medicine['expiry_date']}\n"
        f"Checked At    : {utc_now_iso()}\n\n"
        "Action Required: Please restock this medicine above the minimum threshold.\n"
        "(Sent via shared Amazon SNS topic to confirmed email subscribers.)"
    )

    try:
        get_sns_client().publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message=message,
        )
        return (
            True,
            f"Low-stock SNS email alert sent for {medicine['name']} "
            f"(Qty: {medicine['quantity']} < Threshold: {medicine['threshold']}).",
        )
    except (ClientError, BotoCoreError) as exc:
        logging.exception("Failed to publish SNS alert")
        return False, f"Stock saved, but SNS alert failed: {exc}"


# ---------------------------------------------------------------------------
# Security: CSRF, Session & Role-Based Access Control
# ---------------------------------------------------------------------------
def get_csrf_token():
    """Return the session CSRF token, generating one if absent."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals():
    """Make CSRF token and category choices available in every template."""
    return {
        "csrf_token": get_csrf_token(),
        "categories": ALLOWED_CATEGORIES,
        "sns_configured": bool(SNS_TOPIC_ARN),
    }


@app.before_request
def verify_csrf_on_post():
    """Validate CSRF tokens on all POST requests before routing."""
    if request.method == "POST":
        expected = session.get("_csrf_token", "")
        submitted = request.form.get("csrf_token", "")
        if not expected or not submitted or not hmac.compare_digest(expected, submitted):
            return (
                "Invalid or missing CSRF token. Please go back, refresh the page, and try again.",
                403,
            )


def get_current_user():
    """Load the signed-in user from DynamoDB so role checks stay current."""
    username = session.get("username")
    if not username:
        return None
    try:
        resp = get_users_table().get_item(Key={"username": username})
        return resp.get("Item")
    except (ClientError, BotoCoreError) as exc:
        logging.exception("Error loading current user from DynamoDB")
        flash(f"Could not verify user session with DynamoDB: {exc}", "error")
        return None


def login_required(view_func):
    """Require an authenticated user session for the wrapped route."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        user = get_current_user()
        if not user:
            session.clear()
            flash("Please sign in to access MediStock.", "error")
            return redirect(url_for("login"))
        g.current_user = user
        return view_func(*args, **kwargs)

    return wrapped


def admin_required(view_func):
    """Require an authenticated user with the 'admin' role."""

    @wraps(view_func)
    @login_required
    def wrapped(*args, **kwargs):
        if g.current_user.get("role") != "admin":
            flash("Admin permissions are required to perform that action.", "error")
            return (
                render_template(
                    "dashboard.html",
                    user=g.current_user,
                    medicines=[],
                    users=[],
                    stats={"total": 0, "low_stock": 0, "expiring": 0},
                    search_query="",
                    status_filter="all",
                    access_denied=True,
                ),
                403,
            )
        return view_func(*args, **kwargs)

    return wrapped


# ---------------------------------------------------------------------------
# Validation & Inventory Formatting Helpers
# ---------------------------------------------------------------------------
def to_int(value, default=0):
    """Convert DynamoDB Decimal or numeric strings cleanly to int."""
    if isinstance(value, Decimal):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def validate_medicine_form(form, require_id=True):
    """Validate add/edit medicine form fields and return (data, errors)."""
    errors = []
    medicine_id = ""
    if require_id:
        medicine_id = form.get("medicine_id", "").strip().upper()
        if not MEDICINE_ID_PATTERN.match(medicine_id):
            errors.append(
                "Medicine ID must be 2-32 characters using A-Z, 0-9, '-' or '_' (e.g. MED-101)."
            )

    name = form.get("name", "").strip()
    if not name or len(name) > 100:
        errors.append("Medicine name is required (max 100 characters).")

    category = form.get("category", "").strip()
    if not category or len(category) > 50:
        errors.append("Category is required.")

    batch_number = form.get("batch_number", "").strip()
    if not batch_number or len(batch_number) > 50:
        errors.append("Batch number is required (max 50 characters).")

    expiry_date = form.get("expiry_date", "").strip()
    try:
        datetime.strptime(expiry_date, "%Y-%m-%d")
    except ValueError:
        errors.append("Expiry date must use YYYY-MM-DD format.")

    unit = form.get("unit", "").strip()
    if not unit or len(unit) > 30:
        errors.append("Unit is required (e.g. tablets, vials, boxes).")

    try:
        quantity = int(form.get("quantity", ""))
        if quantity < 0:
            errors.append("Quantity cannot be negative.")
    except ValueError:
        quantity = 0
        errors.append("Quantity must be a whole number (0 or greater).")

    try:
        threshold = int(form.get("threshold", ""))
        if threshold < 0:
            errors.append("Minimum threshold cannot be negative.")
    except ValueError:
        threshold = 0
        errors.append("Minimum threshold must be a whole number (0 or greater).")

    data = {
        "medicine_id": medicine_id,
        "name": name,
        "category": category,
        "batch_number": batch_number,
        "expiry_date": expiry_date,
        "quantity": quantity,
        "threshold": threshold,
        "unit": unit,
    }
    return data, errors


def enrich_medicine_item(item, today=None):
    """Add computed stock and expiry status flags to a DynamoDB medicine item."""
    if today is None:
        today = date.today()

    qty = to_int(item.get("quantity"), 0)
    threshold = to_int(item.get("threshold"), 0)
    is_low_stock = qty < threshold

    expiry_str = item.get("expiry_date", "")
    is_expired = False
    is_expiring_soon = False
    days_left = None

    try:
        exp_date = datetime.strptime(expiry_str, "%Y-%m-%d").date()
        days_left = (exp_date - today).days
        is_expired = days_left < 0
        is_expiring_soon = 0 <= days_left <= 30
    except ValueError:
        pass

    return {
        "medicine_id": item.get("medicine_id", ""),
        "name": item.get("name", ""),
        "category": item.get("category", "Other"),
        "batch_number": item.get("batch_number", ""),
        "expiry_date": expiry_str,
        "quantity": qty,
        "threshold": threshold,
        "unit": item.get("unit", "units"),
        "updated_by": item.get("updated_by", ""),
        "updated_at": item.get("updated_at", ""),
        "is_low_stock": is_low_stock,
        "is_expired": is_expired,
        "is_expiring_soon": is_expiring_soon,
        "days_left": days_left,
    }


# ---------------------------------------------------------------------------
# Routes: Public & Authentication
# ---------------------------------------------------------------------------
@app.route("/health")
def health():
    """Simple health check endpoint."""
    return jsonify({"status": "ok", "region": AWS_REGION})


@app.route("/")
def index():
    """Landing page introducing MediStock and linking to login/dashboard."""
    return render_template("index.html", logged_in=bool(session.get("username")))


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new user in DynamoDB with Werkzeug password hashing."""
    if session.get("username"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        username = request.form.get("username", "").strip().lower()
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        errors = []
        if not USERNAME_PATTERN.match(username):
            errors.append(
                "Username must be 3-30 lowercase characters (a-z, 0-9, '-', '_')."
            )
        if not full_name or len(full_name) > 80:
            errors.append("Full name is required (max 80 characters).")
        if "@" not in email or "." not in email.split("@")[-1]:
            errors.append("Please enter a valid email address.")
        if len(password) < 8:
            errors.append("Password must be at least 8 characters long.")
        if password != confirm_password:
            errors.append("Passwords do not match.")

        if errors:
            for err in errors:
                flash(err, "error")
            return render_template("register.html"), 400

        users_table = get_users_table()
        try:
            # First registered user becomes admin; subsequent users start as staff.
            existing = users_table.scan(Limit=1, ProjectionExpression="username")
            assigned_role = "admin" if len(existing.get("Items", [])) == 0 else "staff"

            users_table.put_item(
                Item={
                    "username": username,
                    "full_name": full_name,
                    "email": email,
                    "password_hash": generate_password_hash(password),
                    "role": assigned_role,
                    "created_at": utc_now_iso(),
                },
                ConditionExpression="attribute_not_exists(username)",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                flash("That username is already taken. Please choose another.", "error")
                return render_template("register.html"), 409
            flash(f"DynamoDB error while registering user: {exc}", "error")
            return render_template("register.html"), 500
        except BotoCoreError as exc:
            flash(f"AWS connection error: {exc}", "error")
            return render_template("register.html"), 500

        flash(
            f"Account '{username}' created with role '{assigned_role}'. Please sign in.",
            "success",
        )
        return redirect(url_for("login"))

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate an existing user and create a Flask session."""
    if session.get("username"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        username = request.form.get("username", "").strip().lower()
        password = request.form.get("password", "")

        if not username or not password:
            flash("Username and password are required.", "error")
            return render_template("login.html"), 400

        try:
            response = get_users_table().get_item(Key={"username": username})
            user = response.get("Item")
        except (ClientError, BotoCoreError) as exc:
            flash(f"DynamoDB error while signing in: {exc}", "error")
            return render_template("login.html"), 500

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid username or password.", "error")
            return render_template("login.html"), 401

        csrf_token = get_csrf_token()
        session.clear()
        session["_csrf_token"] = csrf_token
        session["username"] = user["username"]
        session["full_name"] = user.get("full_name", user["username"])
        session["role"] = user.get("role", "staff")

        flash(f"Welcome back, {session['full_name']} ({session['role']}).", "success")
        return redirect(url_for("dashboard"))

    return render_template("login.html")


@app.route("/logout", methods=["POST"])
def logout():
    """Clear the user's session and redirect to the home page."""
    session.clear()
    flash("You have been signed out.", "success")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Routes: Inventory Dashboard & Medicine Operations
# ---------------------------------------------------------------------------
@app.route("/dashboard")
@login_required
def dashboard():
    """Display real-time medicine inventory, alerts, and admin controls."""
    search_query = request.args.get("q", "").strip().lower()
    status_filter = request.args.get("status", "all").strip().lower()

    medicines = []
    users = []

    try:
        raw_medicines = scan_all_items(get_medicines_table())
        today = date.today()
        medicines = [enrich_medicine_item(item, today) for item in raw_medicines]
        medicines.sort(key=lambda m: (not m["is_low_stock"], m["medicine_id"]))

        if g.current_user.get("role") == "admin":
            raw_users = scan_all_items(get_users_table())
            users = sorted(
                [
                    {
                        "username": u.get("username", ""),
                        "full_name": u.get("full_name", ""),
                        "email": u.get("email", ""),
                        "role": u.get("role", "staff"),
                        "created_at": u.get("created_at", ""),
                    }
                    for u in raw_users
                ],
                key=lambda u: u["username"],
            )
    except (ClientError, BotoCoreError) as exc:
        flash(f"Error reading data from DynamoDB: {exc}", "error")

    stats = {
        "total": len(medicines),
        "low_stock": sum(1 for m in medicines if m["is_low_stock"]),
        "expiring": sum(
            1 for m in medicines if m["is_expired"] or m["is_expiring_soon"]
        ),
    }

    filtered = medicines
    if search_query:
        filtered = [
            m
            for m in filtered
            if search_query in m["medicine_id"].lower()
            or search_query in m["name"].lower()
            or search_query in m["batch_number"].lower()
            or search_query in m["category"].lower()
        ]

    if status_filter == "low_stock":
        filtered = [m for m in filtered if m["is_low_stock"]]
    elif status_filter == "expiring":
        filtered = [
            m for m in filtered if m["is_expired"] or m["is_expiring_soon"]
        ]

    return render_template(
        "dashboard.html",
        user=g.current_user,
        medicines=filtered,
        users=users,
        stats=stats,
        search_query=request.args.get("q", "").strip(),
        status_filter=status_filter,
        access_denied=False,
    )


@app.route("/medicines/add", methods=["POST"])
@admin_required
def add_medicine():
    """Add a new medicine record to DynamoDB (Admin only)."""
    data, errors = validate_medicine_form(request.form, require_id=True)
    if errors:
        for err in errors:
            flash(err, "error")
        return redirect(url_for("dashboard"))

    item = {
        **data,
        "updated_by": g.current_user["username"],
        "updated_at": utc_now_iso(),
    }

    try:
        get_medicines_table().put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(medicine_id)",
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            flash(
                f"Medicine ID '{data['medicine_id']}' already exists. Use a unique ID.",
                "error",
            )
            return redirect(url_for("dashboard"))
        flash(f"DynamoDB error while adding medicine: {exc}", "error")
        return redirect(url_for("dashboard"))
    except BotoCoreError as exc:
        flash(f"AWS connection error: {exc}", "error")
        return redirect(url_for("dashboard"))

    flash(f"Added medicine '{data['name']}' ({data['medicine_id']}).", "success")

    if data["quantity"] < data["threshold"]:
        sent, alert_msg = send_low_stock_alert(item)
        flash(alert_msg, "warning" if sent else "error")

    return redirect(url_for("dashboard"))


@app.route("/medicines/<medicine_id>/adjust", methods=["POST"])
@login_required
def adjust_stock(medicine_id):
    """Restock or dispense medicine quantity and trigger SNS if below threshold."""
    med_id = medicine_id.strip().upper()
    action = request.form.get("action", "").strip().lower()

    if action not in {"restock", "dispense"}:
        flash("Invalid stock adjustment action.", "error")
        return redirect(url_for("dashboard"))

    try:
        amount = int(request.form.get("amount", ""))
        if amount <= 0:
            raise ValueError("Amount must be positive.")
    except ValueError:
        flash("Adjustment amount must be a positive whole number.", "error")
        return redirect(url_for("dashboard"))

    table = get_medicines_table()
    try:
        response = table.get_item(Key={"medicine_id": med_id})
        item = response.get("Item")
        if not item:
            flash(f"Medicine '{med_id}' was not found.", "error")
            return redirect(url_for("dashboard"))

        current_qty = to_int(item.get("quantity"), 0)
        threshold = to_int(item.get("threshold"), 0)
        new_qty = current_qty + amount if action == "restock" else current_qty - amount

        if new_qty < 0:
            flash(
                f"Cannot dispense {amount} {item.get('unit', 'units')} — only {current_qty} in stock.",
                "error",
            )
            return redirect(url_for("dashboard"))

        now_iso = utc_now_iso()
        table.update_item(
            Key={"medicine_id": med_id},
            UpdateExpression="SET quantity = :q, updated_by = :u, updated_at = :t",
            ExpressionAttributeValues={
                ":q": new_qty,
                ":u": g.current_user["username"],
                ":t": now_iso,
            },
        )
    except (ClientError, BotoCoreError) as exc:
        flash(f"DynamoDB error updating stock: {exc}", "error")
        return redirect(url_for("dashboard"))

    verb = "Restocked" if action == "restock" else "Dispensed"
    flash(
        f"{verb} {amount} {item.get('unit', 'units')} for {item.get('name', med_id)}. "
        f"New quantity: {new_qty}.",
        "success",
    )

    if new_qty < threshold:
        updated_item = {
            "medicine_id": med_id,
            "name": item.get("name", med_id),
            "category": item.get("category", "Other"),
            "batch_number": item.get("batch_number", ""),
            "expiry_date": item.get("expiry_date", ""),
            "quantity": new_qty,
            "threshold": threshold,
            "unit": item.get("unit", "units"),
        }
        sent, alert_msg = send_low_stock_alert(updated_item)
        flash(alert_msg, "warning" if sent else "error")

    return redirect(url_for("dashboard"))


@app.route("/medicines/<medicine_id>/edit", methods=["GET", "POST"])
@admin_required
def edit_medicine(medicine_id):
    """Edit full details for an existing medicine record (Admin only)."""
    med_id = medicine_id.strip().upper()
    table = get_medicines_table()

    try:
        response = table.get_item(Key={"medicine_id": med_id})
        item = response.get("Item")
    except (ClientError, BotoCoreError) as exc:
        flash(f"DynamoDB error loading medicine: {exc}", "error")
        return redirect(url_for("dashboard"))

    if not item:
        flash(f"Medicine '{med_id}' was not found.", "error")
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        data, errors = validate_medicine_form(request.form, require_id=False)
        if errors:
            for err in errors:
                flash(err, "error")
            return render_template(
                "edit_medicine.html",
                user=g.current_user,
                medicine=enrich_medicine_item(item),
            ), 400

        now_iso = utc_now_iso()
        try:
            table.update_item(
                Key={"medicine_id": med_id},
                UpdateExpression=(
                    "SET #n = :n, category = :c, batch_number = :b, "
                    "expiry_date = :e, quantity = :q, threshold = :th, "
                    "#u = :un, updated_by = :ub, updated_at = :ua"
                ),
                ExpressionAttributeNames={
                    "#n": "name",
                    "#u": "unit",
                },
                ExpressionAttributeValues={
                    ":n": data["name"],
                    ":c": data["category"],
                    ":b": data["batch_number"],
                    ":e": data["expiry_date"],
                    ":q": data["quantity"],
                    ":th": data["threshold"],
                    ":un": data["unit"],
                    ":ub": g.current_user["username"],
                    ":ua": now_iso,
                },
            )
        except (ClientError, BotoCoreError) as exc:
            flash(f"DynamoDB error updating medicine: {exc}", "error")
            return redirect(url_for("dashboard"))

        flash(f"Updated medicine '{data['name']}' ({med_id}).", "success")

        if data["quantity"] < data["threshold"]:
            updated_item = {**data, "medicine_id": med_id}
            sent, alert_msg = send_low_stock_alert(updated_item)
            flash(alert_msg, "warning" if sent else "error")

        return redirect(url_for("dashboard"))

    return render_template(
        "edit_medicine.html",
        user=g.current_user,
        medicine=enrich_medicine_item(item),
    )


@app.route("/medicines/<medicine_id>/delete", methods=["POST"])
@admin_required
def delete_medicine(medicine_id):
    """Delete a medicine record from DynamoDB (Admin only)."""
    med_id = medicine_id.strip().upper()
    try:
        get_medicines_table().delete_item(
            Key={"medicine_id": med_id},
            ConditionExpression="attribute_exists(medicine_id)",
        )
        flash(f"Deleted medicine '{med_id}'.", "success")
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            flash(f"Medicine '{med_id}' does not exist.", "error")
        else:
            flash(f"DynamoDB error deleting medicine: {exc}", "error")
    except BotoCoreError as exc:
        flash(f"AWS connection error: {exc}", "error")

    return redirect(url_for("dashboard"))


@app.route("/medicines/seed", methods=["POST"])
@admin_required
def seed_sample_medicines():
    """Insert synthetic sample medicines for lab testing (Admin only)."""
    table = get_medicines_table()
    added_count = 0
    skipped_count = 0

    for sample in SAMPLE_MEDICINES:
        item = {
            **sample,
            "updated_by": g.current_user["username"],
            "updated_at": utc_now_iso(),
        }
        try:
            table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(medicine_id)",
            )
            added_count += 1
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                skipped_count += 1
            else:
                flash(f"DynamoDB error loading sample data: {exc}", "error")
                return redirect(url_for("dashboard"))
        except BotoCoreError as exc:
            flash(f"AWS connection error: {exc}", "error")
            return redirect(url_for("dashboard"))

    flash(
        f"Loaded {added_count} synthetic sample medicine(s) ({skipped_count} already existed).",
        "success",
    )
    return redirect(url_for("dashboard"))


@app.route("/alerts/test", methods=["POST"])
@admin_required
def test_sns_alert():
    """Publish a non-private test alert to the configured Amazon SNS topic."""
    sample_alert = {
        "medicine_id": "TEST-000",
        "name": "Sample Verification Medicine",
        "category": "Test",
        "batch_number": "TEST-BATCH",
        "expiry_date": "2027-12-31",
        "quantity": 5,
        "threshold": 20,
        "unit": "units",
    }
    sent, message = send_low_stock_alert(sample_alert)
    flash(message, "success" if sent else "error")
    return redirect(url_for("dashboard"))


@app.route("/users/<target_username>/role", methods=["POST"])
@admin_required
def update_user_role(target_username):
    """Allow an admin to update another user's role ('admin' or 'staff')."""
    target = target_username.strip().lower()
    new_role = request.form.get("role", "").strip().lower()

    if new_role not in ALLOWED_ROLES:
        flash("Invalid role specified.", "error")
        return redirect(url_for("dashboard"))

    if target == g.current_user["username"]:
        flash("You cannot change your own role while signed in.", "error")
        return redirect(url_for("dashboard"))

    try:
        get_users_table().update_item(
            Key={"username": target},
            UpdateExpression="SET #r = :r",
            ConditionExpression="attribute_exists(username)",
            ExpressionAttributeNames={"#r": "role"},
            ExpressionAttributeValues={":r": new_role},
        )
        flash(f"Updated role for '{target}' to '{new_role}'.", "success")
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            flash(f"User '{target}' was not found.", "error")
        else:
            flash(f"DynamoDB error updating user role: {exc}", "error")
    except BotoCoreError as exc:
        flash(f"AWS connection error: {exc}", "error")

    return redirect(url_for("dashboard"))


if __name__ == "__main__":
    # Restricted local testing only; use Gunicorn on EC2.
    app.run(host="127.0.0.1", port=8000, debug=False)
