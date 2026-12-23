# Byte&Bite — Next-Gen Online Food Delivery Platform

**Byte&Bite** is a cloud-native, multi-role online food delivery platform built with **Python (Flask)**, **Boto3**, **HTML5/CSS3/JavaScript**, and designed for **Amazon EC2**, **Amazon DynamoDB**, **AWS IAM Roles (Instance Profiles)**, and **Amazon SNS**.

It runs seamlessly in two clearly separated modes:
1. **Local Demo Mode (`APP_MODE=demo` or automatic fallback in `auto`)** — Persists all users, restaurants, menus, carts, orders, and simulated SNS notifications to `instance/demo_data.json` across restarts, requiring **zero AWS credentials**.
2. **AWS Production Mode (`APP_MODE=aws` or `auto` on EC2)** — Persists all data in **6 Amazon DynamoDB tables** and publishes real-time notifications via **Amazon SNS** using **Boto3's default credential provider chain** (EC2 IAM Instance Profile — never hardcoded keys).

---

## 1. Problem Statement

Traditional food delivery systems struggle with peak-hour traffic scaling, uncoordinated multi-role tracking across customers, restaurant kitchens, and delivery riders, and insecure static credential management. **Byte&Bite** addresses these challenges with:
- Scalable NoSQL data modeling on **Amazon DynamoDB**.
- Automated event-driven notification fan-out on **Amazon SNS**.
- Zero-hardcoded-key security via **AWS IAM Roles & EC2 Instance Profiles**.
- Real-time role-based operational dashboards (Customer, Kitchen, Rider, Admin) served from a single auditable Flask backend (`app.py`).

---

## 2. Key Features

### Customer Experience
- Editorial storefront with live search, featured kitchens, and quick-order bestseller highlights.
- Filterable restaurant discovery (cuisine, veg-friendly, delivery speed, fee, rating).
- Interactive menu pages with dietary badges, dish search, and persistent live shopping bag.
- Checkout with promo codes (`FIRSTBITE`, `CLOUDFAST`, `FEAST100`), rider tips, delivery instructions, and simulated payment selection.
- Real-time order tracker with 6-step visual progress indicator, auto-polling timeline, per-order SNS notification audit, order cancellation (while Placed/Accepted), star ratings/reviews, and 1-click reorder.

### Restaurant Kitchen Portal (`/kitchen`)
- Open / pause restaurant operations live.
- Real-time incoming order queue (`Accept` → `Start Preparing` → `Mark Ready for Pickup` / `Reject`).
- **Full Menu CRUD** — add dishes, edit prices/descriptions/categories, toggle In Stock / Sold Out, and delete items.

### Delivery Rider Dispatch Portal (`/rider`)
- Toggle Online / Offline availability status.
- Claim `READY_FOR_PICKUP` orders (emits instant SNS dispatch alert to customer).
- Active delivery workflow (`Mark Delivered`) and real-time earnings tracker (`₹50/drop + 100% tips`).

### Platform Operations & AWS Console (`/admin`)
- KPI overview: gross revenue, active/delivered orders, kitchens, online riders, users.
- Live orders table, SNS event audit log with manual **Send Test SNS Alert** trigger.
- DynamoDB table architecture reference and embedded least-privilege `iam-policy.json` viewer.

---

## 3. Technology Stack

| Layer | Technology |
|---|---|
| Backend | Python 3.12, Flask 3.x, Gunicorn, Werkzeug Password Hashing |
| AWS SDK | Boto3, Botocore (default credential provider chain) |
| Database | Amazon DynamoDB (6 tables) / Persistent JSON (`instance/demo_data.json`) in Local Demo Mode |
| Notifications | Amazon SNS (topic publish with message attributes) / Local SNS Simulator |
| Access Control | AWS IAM Role + EC2 Instance Profile (least-privilege `iam-policy.json`) + Flask RBAC |
| Compute Hosting | Amazon EC2 (Ubuntu 24.04 / Amazon Linux 2023) |
| Frontend | HTML5 (Jinja2), Vanilla CSS3 (Responsive), Vanilla JavaScript (REST API) |

---

## 4. Project Folder Structure

```text
/home/antigravity/
├── app.py                     # Complete single-file Flask backend + AWS Boto3 integration
├── requirements.txt           # Python dependencies
├── iam-policy.json            # Least-privilege AWS IAM policy document for EC2 role
├── .env.example               # Non-secret runtime configuration template
├── .gitignore                 # Git exclusions
├── README.md                  # Full architecture & deployment documentation
├── templates/
│   ├── base.html              # Shared layout, nav, mode indicator, bag & SNS drawers
│   ├── index.html             # Editorial storefront & AWS workflow overview
│   ├── restaurants.html       # Kitchen browse & filter page
│   ├── restaurant_detail.html # Categorized menu & sticky live cart sidebar
│   ├── checkout.html          # Delivery details, promo codes, tips & order placement
│   ├── orders.html            # Order history & 1-click reorder
│   ├── track_order.html       # Live 6-step tracker, timeline, SNS feed & reviews
│   ├── kitchen.html           # Kitchen order queue & full menu CRUD modal
│   ├── rider.html             # EV rider dispatch & earnings portal
│   ├── admin.html             # Platform ops, SNS audit, DynamoDB & IAM viewer
│   └── auth.html              # Sign in, register & seeded demo role switcher
├── static/
│   ├── css/style.css          # Warm editorial responsive design system
│   ├── js/script.js           # REST API client, live cart sync, drawers & toasts
│   └── images/                # Generated editorial food photography (6 assets)
└── instance/
    └── demo_data.json         # Persistent local demo datastore (auto-seeded)
```

---

## 5. Application Architecture

```text
Customer / Kitchen / Rider / Admin Browsers
                  │
                  ▼ HTTPS (ALB / Nginx)
      Amazon EC2 Instance (Ubuntu)
      ├── Gunicorn + Flask (app.py)
      ├── IAM Instance Profile (iam-policy.json) ──► Zero Hardcoded Keys
      ├── Boto3 DynamoDB Resource ────────────────► 6 Amazon DynamoDB Tables
      └── Boto3 SNS Client ───────────────────────► Amazon SNS Topic (ByteBiteOrderEvents)
                                                        ├── Email / SMS Subscriptions
                                                        └── Dispatch Fan-Out
```

---

## 6. Amazon DynamoDB Table Design

Create these 6 tables in your chosen AWS region (default `ap-south-1`):

| Table Name (Env Var) | Partition Key | Sort Key | Global Secondary Index | Purpose |
|---|---|---|---|---|
| `ByteBiteUsers` (`DYNAMODB_USERS_TABLE`) | `user_id` (S) | — | `email-index` (PK: `email` S) | Users across all 4 roles |
| `ByteBiteRestaurants` (`DYNAMODB_RESTAURANTS_TABLE`) | `restaurant_id` (S) | — | — | Partner kitchens & open/paused state |
| `ByteBiteMenuItems` (`DYNAMODB_MENU_ITEMS_TABLE`) | `restaurant_id` (S) | `item_id` (S) | — | Dish catalog queried by restaurant partition |
| `ByteBiteOrders` (`DYNAMODB_ORDERS_TABLE`) | `order_id` (S) | — | — | Order lifecycle, totals, timeline, reviews |
| `ByteBiteCarts` (`DYNAMODB_CARTS_TABLE`) | `cart_key` (S) | — | — | Persistent user/guest carts |
| `ByteBiteNotifications` (`DYNAMODB_NOTIFICATIONS_TABLE`) | `notification_id` (S) | — | — | SNS publish & delivery audit log |

### AWS CLI Table Creation Commands

```bash
export AWS_REGION=ap-south-1

aws dynamodb create-table --region $AWS_REGION \
  --table-name ByteBiteUsers \
  --attribute-definitions AttributeName=user_id,AttributeType=S AttributeName=email,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH \
  --global-secondary-indexes '[{"IndexName":"email-index","KeySchema":[{"AttributeName":"email","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]' \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name ByteBiteRestaurants \
  --attribute-definitions AttributeName=restaurant_id,AttributeType=S \
  --key-schema AttributeName=restaurant_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name ByteBiteMenuItems \
  --attribute-definitions AttributeName=restaurant_id,AttributeType=S AttributeName=item_id,AttributeType=S \
  --key-schema AttributeName=restaurant_id,KeyType=HASH AttributeName=item_id,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name ByteBiteOrders \
  --attribute-definitions AttributeName=order_id,AttributeType=S \
  --key-schema AttributeName=order_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name ByteBiteCarts \
  --attribute-definitions AttributeName=cart_key,AttributeType=S \
  --key-schema AttributeName=cart_key,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION \
  --table-name ByteBiteNotifications \
  --attribute-definitions AttributeName=notification_id,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST
```

---

## 7. Amazon SNS Topic Configuration

```bash
aws sns create-topic --region ap-south-1 --name ByteBiteOrderEvents

# Optional: subscribe an email endpoint for real order notifications
aws sns subscribe --region ap-south-1 \
  --topic-arn arn:aws:sns:ap-south-1:YOUR_ACCOUNT_ID:ByteBiteOrderEvents \
  --protocol email \
  --notification-endpoint your-email@example.com
```

### Events Published by Byte&Bite
- `USER_REGISTERED` — New customer, kitchen, or rider onboarding.
- `ORDER_PLACED` / `ORDER_CONFIRMATION` — Order routed to kitchen + receipt to customer.
- `ORDER_ACCEPTED` / `ORDER_PREPARING` — Kitchen prep progress updates.
- `ORDER_READY_FOR_PICKUP` — Dispatch alert broadcast to available riders.
- `RIDER_ASSIGNED` / `ORDER_OUT_FOR_DELIVERY` — Live rider pickup alert to customer.
- `ORDER_DELIVERED` — Completion receipt to customer.
- `ORDER_CANCELLED` — Cancellation notice to customer and kitchen.
- `MENU_ITEM_UPDATED` / `RESTAURANT_STATUS_UPDATED` — Operational audit events.

---

## 8. AWS IAM Role & Least-Privilege Policy

1. Open `iam-policy.json` and replace `ACCOUNT_ID` (and region if different from `ap-south-1`).
2. Create an IAM Policy named `ByteBiteEC2LeastPrivilegePolicy` with that JSON.
3. Create an IAM Role (`ByteBiteEC2Role`) with trusted entity **AWS Service → EC2**.
4. Attach `ByteBiteEC2LeastPrivilegePolicy` to `ByteBiteEC2Role`.
5. Attach `ByteBiteEC2Role` as the **IAM Instance Profile** of your EC2 instance.

> **Security Guarantee:** Never set `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY` in `.env`, code, or frontend assets. Boto3 retrieves short-lived temporary credentials automatically from the EC2 Instance Metadata Service (IMDSv2).

---

## 9. Environment Variables (Non-Secret Only)

Copy `.env.example` to `.env` for custom configuration:

| Variable | Default | Description |
|---|---|---|
| `APP_MODE` | `auto` | `demo`, `aws`, or `auto` (falls back safely if AWS is absent) |
| `SECRET_KEY` | generated | Flask session signing key (set a long random value in prod) |
| `HOST` / `PORT` | `127.0.0.1` / `5000` | Bind address and port |
| `AWS_REGION` | `ap-south-1` | AWS region for DynamoDB & SNS |
| `DYNAMODB_*_TABLE` | `ByteBite*` | Physical DynamoDB table names |
| `SNS_TOPIC_ARN` | empty | Full ARN of `ByteBiteOrderEvents` topic |

---

## 10. Local Installation & Execution

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

Open `http://127.0.0.1:5000` in your browser.

### Pre-Seeded Demo Accounts (Local Demo Mode)
| Role | Email | Password | Portal |
|---|---|---|---|
| Customer | `ananya@bytebite.demo` | `Customer@123` | `/restaurants`, `/orders` |
| Kitchen Owner (`Forno Rosso`) | `chef@fornorosso.demo` | `Kitchen@123` | `/kitchen` |
| Delivery Rider | `arjun@riders.demo` | `Rider@123` | `/rider` |
| Ops Admin | `ops@bytebite.demo` | `Admin@123` | `/admin` |

### Valid Promo Codes
- `FIRSTBITE` — 20% off up to ₹150 (min order ₹249)
- `CLOUDFAST` — Free delivery (min order ₹199)
- `FEAST100` — Flat ₹100 off (min order ₹499)

---

## 11. Amazon EC2 Deployment Steps

1. Launch an **Ubuntu 24.04 EC2 instance** (`t3.small` recommended) with Security Group allowing inbound `22` (SSH), `80` (HTTP), and `443` (HTTPS).
2. Attach the `ByteBiteEC2Role` **IAM Instance Profile** (Section 8).
3. SSH in and install system packages:
   ```bash
   sudo apt update && sudo apt install -y python3-venv python3-pip nginx git
   ```
4. Upload or clone the project to `/opt/bytebite` and set up `.venv`:
   ```bash
   cd /opt/bytebite
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. Create `/opt/bytebite/.env` with `APP_MODE=aws`, `FLASK_ENV=production`, a random `SECRET_KEY`, `AWS_REGION`, table names, and `SNS_TOPIC_ARN` (no AWS keys!).
6. Run with Gunicorn (recommended behind Nginx reverse proxy):
   ```bash
   gunicorn -w 3 -b 127.0.0.1:5000 app:app
   ```
7. Optionally configure a `systemd` unit (`/etc/systemd/system/bytebite.service`) to auto-start on reboot and Nginx to proxy port `80` → `127.0.0.1:5000`.
8. Seed your initial restaurants/menu/admin account into DynamoDB (or run `build_seed_data()` once via a one-off Python command against `AWSDynamoStore`).

---

## 12. Testing Instructions

Verify health, pages, and full order lifecycle locally:
```bash
curl http://127.0.0.1:5000/api/health
```
Sign in with each demo role on `/auth` to walk through:
1. **Customer:** Browse → Filter → Add to Bag → Apply `FIRSTBITE` → Checkout → Live Tracker.
2. **Kitchen:** Accept → Start Preparing → Mark Ready for Pickup → Add/Edit/Delete Menu Item.
3. **Rider:** Claim ready order → Mark Delivered → Verify updated earnings.
4. **Admin:** Inspect Orders, Users, SNS Audit Feed, DynamoDB Schema, and IAM Policy JSON.

> **Note:** In Local Demo Mode, DynamoDB and SNS operations are executed against the persistent local datastore and SNS simulator. Real AWS connectivity must be verified after provisioning the DynamoDB tables, SNS topic, and EC2 IAM Instance Profile in your AWS account.
