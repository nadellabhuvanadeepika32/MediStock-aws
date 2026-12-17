# MediStock — Cloud-Based Medical Inventory Management System

MediStock is a beginner-friendly cloud application built with **Python**, **Flask**, and **AWS** (`EC2`, `IAM`, `DynamoDB`, and `SNS`). It tracks medicine stock quantities, batch numbers, expiry dates, and minimum thresholds, and sends automated email notifications via Amazon SNS when stock drops below threshold.

> **Lab Notice:** Use synthetic sample data only. The lab setup runs over HTTP on port `8000`; real healthcare deployments must use HTTPS, hardened network rules, and strict compliance controls.

## Repository Structure

```text
MediStock/
├── templates/
│   ├── index.html
│   ├── login.html
│   ├── register.html
│   ├── dashboard.html
│   └── edit_medicine.html
├── app.py
├── requirements.txt
├── README.md
└── .gitignore
```

## AWS Resources Used (`us-east-1`)

| Service | Resource Name | Purpose |
| --- | --- | --- |
| **Amazon DynamoDB** | `MediStockUsers` (PK: `username` String) | Stores hashed user credentials and roles (`admin` / `staff`) |
| **Amazon DynamoDB** | `MediStockMedicines` (PK: `medicine_id` String) | Stores medicine inventory, batch numbers, expiry dates, quantities, and thresholds |
| **Amazon SNS** | `MediStockLowStockAlerts` (Standard Topic) | Sends shared-topic email alerts to confirmed subscribers when `quantity < threshold` |
| **AWS IAM** | `MediStockEC2Role` (EC2 Instance Role) | Grants EC2 least-privilege access to the two DynamoDB tables and SNS topic without access keys |
| **Amazon EC2** | `MediStock-Server` (`t2.micro` or `t3.micro`, Amazon Linux 2023) | Hosts the Flask + Gunicorn web server on TCP port `8000` |

## Environment Variables

Configure these environment variables on your EC2 instance before starting the app (never commit secrets or ARNs with account IDs to GitHub):

```bash
export AWS_REGION="us-east-1"
export DYNAMODB_USERS_TABLE="MediStockUsers"
export DYNAMODB_MEDICINES_TABLE="MediStockMedicines"
export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:<YOUR_ACCOUNT_ID>:MediStockLowStockAlerts"
export FLASK_SECRET_KEY="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
```

## Setup & Run Commands (Amazon Linux 2023 EC2)

```bash
# 1. Install Git and Python 3
sudo dnf update -y
sudo dnf install -y git python3 python3-pip

# 2. Clone your GitHub repository and enter it
git clone https://github.com/<YOUR_USERNAME>/<YOUR_REPO>.git
cd <YOUR_REPO>

# 3. Create virtual environment and install dependencies
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 4. Export environment variables (see section above), then start Gunicorn
gunicorn --bind 0.0.0.0:8000 app:app
```

Open `http://<EC2_PUBLIC_IP>:8000` in your browser. Press `Ctrl+C` in the terminal to stop Gunicorn.

## Key Features

- **Role-Based Authentication:** First registered account becomes `admin`; additional accounts start as `staff`. Passwords are hashed with Werkzeug (`generate_password_hash` / `check_password_hash`), sessions use signed cookies, and every `POST` form validates a CSRF token.
- **Real-Time Inventory Tracking:** Search by ID, name, batch, or category; filter by low-stock or expiring/expired status (`<= 30` days).
- **Stock Adjustments & Automated SNS Alerts:** Restocking (`+`) or dispensing (`-`) updates DynamoDB immediately and publishes non-private inventory alert details to `MediStockLowStockAlerts` whenever `quantity < threshold`.
- **Admin Controls:** Add/edit/delete medicines, load synthetic sample records, send a test SNS email, and update user roles.
