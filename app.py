"""
Byte&Bite — Next-Gen Online Food Delivery Platform
Single-file Flask backend integrating Amazon DynamoDB, Amazon SNS, AWS IAM
(via Boto3 default credential provider chain), and persistent Local Demo Mode.

SECURITY NOTES:
- Never hardcode AWS access keys or secret keys anywhere in this application.
- On Amazon EC2, attach an IAM Instance Profile with the least-privilege policy
  defined in iam-policy.json so Boto3 authenticates automatically.
- Environment variables are used strictly for non-secret configuration.
"""

from __future__ import annotations

import copy
import functools
import json
import logging
import os
import secrets
import tempfile
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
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
# Configuration & Logging
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
DEMO_DATA_PATH = INSTANCE_DIR / "demo_data.json"
IAM_POLICY_PATH = BASE_DIR / "iam-policy.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("bytebite")

AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")
APP_MODE_CONFIG = os.environ.get("APP_MODE", "auto").strip().lower()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()

TABLE_CONFIG = {
    "users": os.environ.get("DYNAMODB_USERS_TABLE", "ByteBiteUsers"),
    "restaurants": os.environ.get("DYNAMODB_RESTAURANTS_TABLE", "ByteBiteRestaurants"),
    "menu_items": os.environ.get("DYNAMODB_MENU_ITEMS_TABLE", "ByteBiteMenuItems"),
    "orders": os.environ.get("DYNAMODB_ORDERS_TABLE", "ByteBiteOrders"),
    "carts": os.environ.get("DYNAMODB_CARTS_TABLE", "ByteBiteCarts"),
    "notifications": os.environ.get(
        "DYNAMODB_NOTIFICATIONS_TABLE", "ByteBiteNotifications"
    ),
}

ORDER_STATUSES = [
    "PLACED",
    "ACCEPTED",
    "PREPARING",
    "READY_FOR_PICKUP",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "CANCELLED",
]

ALLOWED_TRANSITIONS = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"PREPARING", "CANCELLED"},
    "PREPARING": {"READY_FOR_PICKUP", "CANCELLED"},
    "READY_FOR_PICKUP": {"OUT_FOR_DELIVERY"},
    "OUT_FOR_DELIVERY": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

PROMO_CODES = {
    "FIRSTBITE": {
        "code": "FIRSTBITE",
        "type": "percent",
        "value": 20,
        "max_discount": 150,
        "min_order": 249,
        "description": "20% off up to ₹150 on orders ₹249+",
    },
    "CLOUDFAST": {
        "code": "CLOUDFAST",
        "type": "free_delivery",
        "value": 0,
        "max_discount": 99,
        "min_order": 199,
        "description": "Free delivery on orders ₹199+",
    },
    "FEAST100": {
        "code": "FEAST100",
        "type": "flat",
        "value": 100,
        "max_discount": 100,
        "min_order": 499,
        "description": "Flat ₹100 off on orders ₹499+",
    },
}

TAX_RATE = 0.05  # 5% GST
RIDER_DELIVERY_PAYOUT_BASE = 35
RIDER_DELIVERY_PAYOUT_BONUS = 15

DYNAMODB_SCHEMA_DOCS = [
    {
        "table_key": "users",
        "table_name": TABLE_CONFIG["users"],
        "partition_key": "user_id (S)",
        "sort_key": "—",
        "gsi": "email-index (PK: email)",
        "purpose": "Customers, restaurant kitchen staff, delivery riders, and platform ops admins.",
    },
    {
        "table_key": "restaurants",
        "table_name": TABLE_CONFIG["restaurants"],
        "partition_key": "restaurant_id (S)",
        "sort_key": "—",
        "gsi": "—",
        "purpose": "Partner restaurant metadata, cuisine, delivery fee, open/closed operational state.",
    },
    {
        "table_key": "menu_items",
        "table_name": TABLE_CONFIG["menu_items"],
        "partition_key": "restaurant_id (S)",
        "sort_key": "item_id (S)",
        "gsi": "—",
        "purpose": "Full dish catalogs per restaurant supporting fast single-partition menu queries.",
    },
    {
        "table_key": "orders",
        "table_name": TABLE_CONFIG["orders"],
        "partition_key": "order_id (S)",
        "sort_key": "—",
        "gsi": "—",
        "purpose": "End-to-end order lifecycle, pricing breakdown, rider assignment, timeline, and reviews.",
    },
    {
        "table_key": "carts",
        "table_name": TABLE_CONFIG["carts"],
        "partition_key": "cart_key (S)",
        "sort_key": "—",
        "gsi": "—",
        "purpose": "Persistent shopping carts keyed by authenticated user ID or guest token.",
    },
    {
        "table_key": "notifications",
        "table_name": TABLE_CONFIG["notifications"],
        "partition_key": "notification_id (S)",
        "sort_key": "—",
        "gsi": "—",
        "purpose": "Audit log of every Amazon SNS publish event and simulated local notification.",
    },
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def make_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


def to_decimal(value: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB serialization."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, list):
        return [to_decimal(v) for v in value]
    if isinstance(value, dict):
        return {k: to_decimal(v) for k, v in value.items()}
    return value


def from_decimal(value: Any) -> Any:
    """Recursively convert DynamoDB Decimals back to int/float for JSON."""
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    if isinstance(value, list):
        return [from_decimal(v) for v in value]
    if isinstance(value, dict):
        return {k: from_decimal(v) for k, v in value.items()}
    return value


def safe_user(user: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not user:
        return None
    return {k: v for k, v in user.items() if k != "password_hash"}


def compute_cart_totals(
    cart: Dict[str, Any], restaurant: Optional[Dict[str, Any]]
) -> Dict[str, Any]:
    items = cart.get("items", [])
    subtotal = round(sum(float(i["price"]) * int(i["qty"]) for i in items), 2)
    delivery_fee = 0.0
    if items and restaurant:
        delivery_fee = float(restaurant.get("delivery_fee", 39))
    promo_code = (cart.get("promo_code") or "").upper().strip()
    discount = 0.0
    promo_info = None
    if promo_code and promo_code in PROMO_CODES and items:
        rule = PROMO_CODES[promo_code]
        if subtotal >= rule["min_order"]:
            promo_info = rule
            if rule["type"] == "percent":
                discount = min(
                    round(subtotal * rule["value"] / 100.0, 2),
                    float(rule["max_discount"]),
                )
            elif rule["type"] == "flat":
                discount = float(rule["value"])
            elif rule["type"] == "free_delivery":
                discount = delivery_fee
        else:
            promo_code = ""
    taxable = max(subtotal - discount, 0.0)
    tax = round(taxable * TAX_RATE, 2) if items else 0.0
    tip = round(max(float(cart.get("tip", 0) or 0), 0.0), 2) if items else 0.0
    total = round(max(subtotal - discount + delivery_fee + tax + tip, 0.0), 2)
    item_count = sum(int(i["qty"]) for i in items)
    return {
        "restaurant_id": cart.get("restaurant_id"),
        "restaurant_name": restaurant.get("name") if restaurant else None,
        "restaurant_image": restaurant.get("image_url") if restaurant else None,
        "restaurant_open": restaurant.get("is_open", True) if restaurant else True,
        "delivery_time_mins": restaurant.get("delivery_time_mins", 30)
        if restaurant
        else 30,
        "items": items,
        "item_count": item_count,
        "subtotal": subtotal,
        "delivery_fee": round(delivery_fee, 2),
        "promo_code": promo_code,
        "promo_description": promo_info["description"] if promo_info else None,
        "discount": round(discount, 2),
        "tax": tax,
        "tip": tip,
        "total": total,
    }


def validate_email(email: str) -> bool:
    email = (email or "").strip()
    return "@" in email and "." in email.split("@")[-1] and len(email) <= 120


# ---------------------------------------------------------------------------
# Realistic Seed Data for Byte&Bite
# ---------------------------------------------------------------------------


def build_seed_data() -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    ts = lambda mins_ago: (now - timedelta(minutes=mins_ago)).replace(
        microsecond=0
    ).isoformat()

    users = {
        "usr_customer_01": {
            "user_id": "usr_customer_01",
            "email": "ananya@bytebite.demo",
            "name": "Ananya Sharma",
            "phone": "+91 98201 44510",
            "role": "customer",
            "password_hash": generate_password_hash("Customer@123"),
            "address": "Flat 402, Palm Grove Residency, Indiranagar, Bengaluru 560038",
            "restaurant_id": None,
            "is_available": True,
            "vehicle_type": None,
            "created_at": ts(4200),
        },
        "usr_kitchen_01": {
            "user_id": "usr_kitchen_01",
            "email": "chef@fornorosso.demo",
            "name": "Chef Matteo Rossi",
            "phone": "+91 98450 22319",
            "role": "kitchen",
            "password_hash": generate_password_hash("Kitchen@123"),
            "address": "100 Feet Road, Indiranagar, Bengaluru 560038",
            "restaurant_id": "rst_forno_rosso",
            "is_available": True,
            "vehicle_type": None,
            "created_at": ts(5000),
        },
        "usr_kitchen_02": {
            "user_id": "usr_kitchen_02",
            "email": "kitchen@nizamshandi.demo",
            "name": "Chef Farhan Siddiqui",
            "phone": "+91 98450 77812",
            "role": "kitchen",
            "password_hash": generate_password_hash("Kitchen@123"),
            "address": "12th Main, HAL 2nd Stage, Bengaluru 560008",
            "restaurant_id": "rst_nizams_handi",
            "is_available": True,
            "vehicle_type": None,
            "created_at": ts(4900),
        },
        "usr_rider_01": {
            "user_id": "usr_rider_01",
            "email": "arjun@riders.demo",
            "name": "Arjun Verma",
            "phone": "+91 99001 88123",
            "role": "rider",
            "password_hash": generate_password_hash("Rider@123"),
            "address": "Koramangala 4th Block, Bengaluru 560034",
            "restaurant_id": None,
            "is_available": True,
            "vehicle_type": "Electric Scooter (EV)",
            "created_at": ts(3800),
        },
        "usr_rider_02": {
            "user_id": "usr_rider_02",
            "email": "meera@riders.demo",
            "name": "Meera Nair",
            "phone": "+91 99001 66402",
            "role": "rider",
            "password_hash": generate_password_hash("Rider@123"),
            "address": "Domlur Layout, Bengaluru 560071",
            "restaurant_id": None,
            "is_available": True,
            "vehicle_type": "Electric Bike",
            "created_at": ts(3600),
        },
        "usr_admin_01": {
            "user_id": "usr_admin_01",
            "email": "ops@bytebite.demo",
            "name": "Rohan Kulkarni",
            "phone": "+91 98111 00940",
            "role": "admin",
            "password_hash": generate_password_hash("Admin@123"),
            "address": "Byte&Bite HQ, MG Road, Bengaluru 560001",
            "restaurant_id": None,
            "is_available": True,
            "vehicle_type": None,
            "created_at": ts(7200),
        },
    }

    restaurants = {
        "rst_forno_rosso": {
            "restaurant_id": "rst_forno_rosso",
            "name": "Forno Rosso",
            "cuisine": "Italian & Wood-Fired Pizza",
            "tagline": "72-hour fermented sourdough pies straight from a brick hearth",
            "description": "Neapolitan wood-fired pizzas crafted with San Marzano DOP tomatoes, creamy burrata, and hand-stretched sourdough baked at 485°C.",
            "address": "100 Feet Road, Indiranagar, Bengaluru",
            "rating": 4.8,
            "review_count": 342,
            "delivery_time_mins": 26,
            "delivery_fee": 39,
            "min_order": 199,
            "is_open": True,
            "is_veg_friendly": True,
            "featured": True,
            "image_url": "/static/images/rest_pizza.jpg",
            "owner_user_id": "usr_kitchen_01",
            "created_at": ts(5000),
        },
        "rst_nizams_handi": {
            "restaurant_id": "rst_nizams_handi",
            "name": "Nizam's Handi",
            "cuisine": "Hyderabadi & Biryani",
            "tagline": "Slow-sealed saffron dum biryani cooked in terracotta handis",
            "description": "Fragrant aged basmati layered with caramelized birista, hand-pounded whole spices, tender marinated cuts, and house-churned mint raita.",
            "address": "12th Main, HAL 2nd Stage, Bengaluru",
            "rating": 4.9,
            "review_count": 518,
            "delivery_time_mins": 32,
            "delivery_fee": 29,
            "min_order": 220,
            "is_open": True,
            "is_veg_friendly": True,
            "featured": True,
            "image_url": "/static/images/rest_biryani.jpg",
            "owner_user_id": "usr_kitchen_02",
            "created_at": ts(4900),
        },
        "rst_kuro_ramen": {
            "restaurant_id": "rst_kuro_ramen",
            "name": "Kuro Ramen Bar",
            "cuisine": "Japanese & Ramen",
            "tagline": "18-hour simmered broths, springy noodles, and jammy ajitama",
            "description": "Small-batch Tokyo-style ramen bowls, crisp karaage, and sesame rice bowls built for clean, comforting heat.",
            "address": "80 Feet Road, Koramangala 4th Block",
            "rating": 4.7,
            "review_count": 264,
            "delivery_time_mins": 29,
            "delivery_fee": 45,
            "min_order": 250,
            "is_open": True,
            "is_veg_friendly": True,
            "featured": True,
            "image_url": "/static/images/rest_ramen.jpg",
            "owner_user_id": "usr_kitchen_01",
            "created_at": ts(4800),
        },
        "rst_sizzle_smash": {
            "restaurant_id": "rst_sizzle_smash",
            "name": "Sizzle & Smash",
            "cuisine": "Burgers & Grill",
            "tagline": "Lace-edged smashed patties on warm toasted brioche",
            "description": "Bold house-ground smash burgers layered with aged cheddar, tangy house pickles, caramelized onions, and rosemary sea-salt fries.",
            "address": "Church Street, Ashok Nagar, Bengaluru",
            "rating": 4.6,
            "review_count": 409,
            "delivery_time_mins": 22,
            "delivery_fee": 35,
            "min_order": 180,
            "is_open": True,
            "is_veg_friendly": True,
            "featured": True,
            "image_url": "/static/images/rest_burger.jpg",
            "owner_user_id": "usr_kitchen_01",
            "created_at": ts(4700),
        },
        "rst_tiffin_temple": {
            "restaurant_id": "rst_tiffin_temple",
            "name": "Tiffin Temple",
            "cuisine": "South Indian",
            "tagline": "Crisp ghee roast dosas, stone-ground chutneys, and filter kaapi",
            "description": "A pure vegetarian heritage kitchen serving fermented heirloom rice batters, spiced Mysore masala cones, and comforting drumstick sambar.",
            "address": "4th Block, Jayanagar, Bengaluru",
            "rating": 4.9,
            "review_count": 621,
            "delivery_time_mins": 19,
            "delivery_fee": 20,
            "min_order": 120,
            "is_open": True,
            "is_veg_friendly": True,
            "featured": True,
            "image_url": "/static/images/rest_south_indian.jpg",
            "owner_user_id": "usr_kitchen_02",
            "created_at": ts(4600),
        },
    }

    menu_seed = [
        # Forno Rosso
        ("rst_forno_rosso", "itm_fr_01", "Burrata & Pepperoni Pie", "Wood-Fired Pizzas", "Blistered sourdough crust, San Marzano sauce, crisp pepperoni cups, fresh torn burrata and basil oil.", 549, False, True, 16, 860),
        ("rst_forno_rosso", "itm_fr_02", "Classic Margherita DOP", "Wood-Fired Pizzas", "Crushed plum tomatoes, fior di latte mozzarella, cold-pressed EVOO, and sweet garden basil.", 389, True, True, 14, 710),
        ("rst_forno_rosso", "itm_fr_03", "Truffle Mushroom Bianca", "Wood-Fired Pizzas", "Roasted cremini and shiitake mushrooms, garlic cream base, thyme, parmesan shavings, black truffle drizzle.", 479, True, False, 15, 760),
        ("rst_forno_rosso", "itm_fr_04", "Roasted Garlic Rosemary Knots", "Small Plates", "Warm hand-tied sourdough knots brushed with confit garlic butter and sea salt.", 219, True, False, 10, 420),
        ("rst_forno_rosso", "itm_fr_05", "Classic Tiramisu Jar", "Desserts", "Espresso-soaked savoiardi layered with whipped mascarpone and Dutch-process cocoa.", 269, True, True, 5, 380),
        ("rst_forno_rosso", "itm_fr_06", "Blood Orange Craft Soda", "Beverages", "Sparkling Sicilian blood orange refresher with crushed rosemary.", 149, True, False, 3, 120),
        # Nizam's Handi
        ("rst_nizams_handi", "itm_nh_01", "Royal Chicken Dum Biryani", "Signature Handis", "Clay-pot sealed basmati layered with spiced chicken, saffron milk, birista, served with mirchi ka salan and raita.", 399, False, True, 18, 790),
        ("rst_nizams_handi", "itm_nh_02", "Subz Paneer Zafrani Biryani", "Signature Handis", "Charred malai paneer cubes and seasonal vegetables slow-cooked under aromatic saffron rice.", 349, True, True, 16, 680),
        ("rst_nizams_handi", "itm_nh_03", "Gosht Dum Biryani (Mutton)", "Signature Handis", "Melt-in-the-mouth slow-braised mutton shoulder with rose water, mint, and long-grain basmati.", 499, False, False, 22, 890),
        ("rst_nizams_handi", "itm_nh_04", "Mirchi Galouti Kebabs", "Kebabs & Starters", "Smoky clove-infused melt-away medallions served on crisp mini warqi parathas.", 329, False, False, 12, 460),
        ("rst_nizams_handi", "itm_nh_05", "Double Ka Meetha", "Desserts", "Saffron-cardamom rabri drizzled over ghee-toasted brioche with roasted pistachios.", 189, True, False, 6, 410),
        ("rst_nizams_handi", "itm_nh_06", "Smoked Jeera Chaas", "Beverages", "Chilled probiotic buttermilk tempered with roasted cumin, ginger, and curry leaf.", 99, True, False, 3, 95),
        # Kuro Ramen Bar
        ("rst_kuro_ramen", "itm_kr_01", "Signature Tonkotsu Ramen", "Ramen Bowls", "Rich 18-hour golden broth, handmade alkaline noodles, charred chashu, ajitama egg, bamboo shoots, nori.", 489, False, True, 14, 720),
        ("rst_kuro_ramen", "itm_kr_02", "Spicy Miso Yasai Ramen", "Ramen Bowls", "Roasted red miso broth with charred sweet corn, bok choy, crispy tofu, chili sesame oil, and scallions.", 419, True, True, 12, 580),
        ("rst_kuro_ramen", "itm_kr_03", "Crispy Chicken Gyoza (6 pcs)", "Small Plates", "Pan-seared lacy dumplings filled with ginger-scallion chicken, served with yuzu soy dip.", 279, False, False, 10, 390),
        ("rst_kuro_ramen", "itm_kr_04", "Garlic Edamame Toss", "Small Plates", "Steamed green soybeans finished in toasted sesame chili glaze and flaky salt.", 219, True, False, 6, 260),
        ("rst_kuro_ramen", "itm_kr_05", "Matcha Yuzu Cheesecake", "Desserts", "Silky baked Uji matcha cheesecake balanced with bright Japanese yuzu curd.", 299, True, False, 5, 340),
        ("rst_kuro_ramen", "itm_kr_06", "Iced Peach Sencha Tea", "Beverages", "Cold-brewed Japanese green tea infused with ripe white peach.", 169, True, False, 3, 80),
        # Sizzle & Smash
        ("rst_sizzle_smash", "itm_ss_01", "Double Cheddar Smash", "Smash Burgers", "Two crispy seared patties, double aged cheddar, caramelized onions, house herb mayo, dill pickles on brioche.", 369, False, True, 11, 780),
        ("rst_sizzle_smash", "itm_ss_02", "Crispy Truffle Shroom Burger", "Smash Burgers", "Golden panko portobello patty, melted gouda, pickled shallots, smoked garlic aioli.", 319, True, True, 12, 640),
        ("rst_sizzle_smash", "itm_ss_03", "Peri-Peri Crunch Chicken", "Smash Burgers", "Buttermilk fried thigh tossed in house peri-peri dust, crisp slaw, and lime crema.", 349, False, False, 12, 710),
        ("rst_sizzle_smash", "itm_ss_04", "Rosemary Sea-Salt Fries", "Sides & Dips", "Twice-cooked skin-on potato batons tossed with crispy rosemary and flaky salt.", 169, True, True, 8, 430),
        ("rst_sizzle_smash", "itm_ss_05", "Salted Caramel Malt Shake", "Beverages", "Thick hand-spun vanilla bean gelato shake with burnt sugar caramel.", 229, True, False, 4, 490),
        ("rst_sizzle_smash", "itm_ss_06", "Warm Brownie Skillet", "Desserts", "Fudgy single-origin dark chocolate square topped with toasted walnuts.", 219, True, False, 6, 420),
        # Tiffin Temple
        ("rst_tiffin_temple", "itm_tt_01", "Ghee Mysore Masala Dosa", "Crisp Dosas", "Golden heirloom rice crepe smeared with spicy red garlic chutney and potato palya, served with sambar & 2 chutneys.", 189, True, True, 10, 440),
        ("rst_tiffin_temple", "itm_tt_02", "Podi Ghee Idli (3 pcs)", "Tiffin Classics", "Cloud-soft steamed idlis drenched in aromatic roasted lentil gunpowder and cultured ghee.", 149, True, True, 7, 320),
        ("rst_tiffin_temple", "itm_tt_03", "Rava Onion Masala Dosa", "Crisp Dosas", "Lacy semolina crepe studded with caramelized shallots, ginger, green chili, and curry leaves.", 199, True, False, 11, 460),
        ("rst_tiffin_temple", "itm_tt_04", "Crispy Medu Vada (2 pcs)", "Tiffin Classics", "Airy black-gram fritters with cracked pepper, paired with coconut chutney and hot sambar.", 129, True, False, 8, 310),
        ("rst_tiffin_temple", "itm_tt_05", "Kumbakonam Filter Kaapi", "Beverages", "Single-estate Chikmagalur chicory decoction frothed with velvety farm milk (spill-proof flask).", 99, True, True, 4, 110),
        ("rst_tiffin_temple", "itm_tt_06", "Pineapple Kesari Bath", "Desserts", "Ghee-roasted semolina pudding infused with saffron strands, cardamom, and ripe pineapple.", 139, True, False, 5, 290),
    ]

    menu_items: Dict[str, Dict[str, Any]] = {}
    for (
        rest_id,
        item_id,
        name,
        category,
        description,
        price,
        is_veg,
        bestseller,
        prep_mins,
        calories,
    ) in menu_seed:
        menu_items[item_id] = {
            "restaurant_id": rest_id,
            "item_id": item_id,
            "name": name,
            "category": category,
            "description": description,
            "price": price,
            "is_veg": is_veg,
            "is_available": True,
            "is_bestseller": bestseller,
            "prep_time_mins": prep_mins,
            "calories": calories,
            "image_url": restaurants[rest_id]["image_url"],
            "updated_at": ts(2000),
        }

    orders = {
        "ord_bb1001": {
            "order_id": "ord_bb1001",
            "customer_id": "usr_customer_01",
            "customer_name": "Ananya Sharma",
            "customer_email": "ananya@bytebite.demo",
            "customer_phone": "+91 98201 44510",
            "restaurant_id": "rst_forno_rosso",
            "restaurant_name": "Forno Rosso",
            "rider_id": None,
            "rider_name": None,
            "items": [
                {
                    "item_id": "itm_fr_01",
                    "name": "Burrata & Pepperoni Pie",
                    "price": 549,
                    "qty": 1,
                    "notes": "Extra basil on top",
                },
                {
                    "item_id": "itm_fr_04",
                    "name": "Roasted Garlic Rosemary Knots",
                    "price": 219,
                    "qty": 1,
                    "notes": "",
                },
            ],
            "subtotal": 768,
            "delivery_fee": 39,
            "discount": 100,
            "tax": 33.4,
            "tip": 30,
            "total": 770.4,
            "promo_code": "FEAST100",
            "delivery_address": "Flat 402, Palm Grove Residency, Indiranagar, Bengaluru 560038",
            "delivery_instructions": "Leave with lobby security if unanswered",
            "payment_method": "UPI (Simulated)",
            "payment_status": "PAID",
            "status": "PREPARING",
            "timeline": [
                {
                    "status": "PLACED",
                    "actor": "Ananya Sharma",
                    "role": "customer",
                    "message": "Order placed and queued for kitchen confirmation.",
                    "timestamp": ts(18),
                },
                {
                    "status": "ACCEPTED",
                    "actor": "Chef Matteo Rossi",
                    "role": "kitchen",
                    "message": "Accepted by Forno Rosso kitchen team.",
                    "timestamp": ts(15),
                },
                {
                    "status": "PREPARING",
                    "actor": "Chef Matteo Rossi",
                    "role": "kitchen",
                    "message": "Hand-stretching sourdough base; entering wood-fired hearth.",
                    "timestamp": ts(11),
                },
            ],
            "rating": None,
            "review": None,
            "created_at": ts(18),
            "updated_at": ts(11),
        },
        "ord_bb1002": {
            "order_id": "ord_bb1002",
            "customer_id": "usr_customer_01",
            "customer_name": "Ananya Sharma",
            "customer_email": "ananya@bytebite.demo",
            "customer_phone": "+91 98201 44510",
            "restaurant_id": "rst_nizams_handi",
            "restaurant_name": "Nizam's Handi",
            "rider_id": None,
            "rider_name": None,
            "items": [
                {
                    "item_id": "itm_nh_01",
                    "name": "Royal Chicken Dum Biryani",
                    "price": 399,
                    "qty": 2,
                    "notes": "Medium spice please",
                }
            ],
            "subtotal": 798,
            "delivery_fee": 29,
            "discount": 0,
            "tax": 39.9,
            "tip": 40,
            "total": 906.9,
            "promo_code": "",
            "delivery_address": "Flat 402, Palm Grove Residency, Indiranagar, Bengaluru 560038",
            "delivery_instructions": "Ring bell once",
            "payment_method": "Card (Simulated)",
            "payment_status": "PAID",
            "status": "READY_FOR_PICKUP",
            "timeline": [
                {
                    "status": "PLACED",
                    "actor": "Ananya Sharma",
                    "role": "customer",
                    "message": "Order placed for two Royal Chicken Dum Biryani handis.",
                    "timestamp": ts(28),
                },
                {
                    "status": "ACCEPTED",
                    "actor": "Chef Farhan Siddiqui",
                    "role": "kitchen",
                    "message": "Accepted by Nizam's Handi.",
                    "timestamp": ts(24),
                },
                {
                    "status": "PREPARING",
                    "actor": "Chef Farhan Siddiqui",
                    "role": "kitchen",
                    "message": "Sealing terracotta handis with saffron and raita.",
                    "timestamp": ts(18),
                },
                {
                    "status": "READY_FOR_PICKUP",
                    "actor": "Chef Farhan Siddiqui",
                    "role": "kitchen",
                    "message": "Hot and sealed! Ready at dispatch counter for rider pickup.",
                    "timestamp": ts(5),
                },
            ],
            "rating": None,
            "review": None,
            "created_at": ts(28),
            "updated_at": ts(5),
        },
        "ord_bb1003": {
            "order_id": "ord_bb1003",
            "customer_id": "usr_customer_01",
            "customer_name": "Ananya Sharma",
            "customer_email": "ananya@bytebite.demo",
            "customer_phone": "+91 98201 44510",
            "restaurant_id": "rst_tiffin_temple",
            "restaurant_name": "Tiffin Temple",
            "rider_id": "usr_rider_01",
            "rider_name": "Arjun Verma",
            "items": [
                {
                    "item_id": "itm_tt_01",
                    "name": "Ghee Mysore Masala Dosa",
                    "price": 189,
                    "qty": 2,
                    "notes": "Crispy edges",
                },
                {
                    "item_id": "itm_tt_05",
                    "name": "Kumbakonam Filter Kaapi",
                    "price": 99,
                    "qty": 1,
                    "notes": "",
                },
            ],
            "subtotal": 477,
            "delivery_fee": 20,
            "discount": 95.4,
            "tax": 19.08,
            "tip": 25,
            "total": 445.68,
            "promo_code": "FIRSTBITE",
            "delivery_address": "Flat 402, Palm Grove Residency, Indiranagar, Bengaluru 560038",
            "delivery_instructions": "Call on arrival",
            "payment_method": "UPI (Simulated)",
            "payment_status": "PAID",
            "status": "DELIVERED",
            "timeline": [
                {
                    "status": "PLACED",
                    "actor": "Ananya Sharma",
                    "role": "customer",
                    "message": "Morning breakfast order placed.",
                    "timestamp": ts(190),
                },
                {
                    "status": "ACCEPTED",
                    "actor": "Chef Farhan Siddiqui",
                    "role": "kitchen",
                    "message": "Order confirmed by Tiffin Temple.",
                    "timestamp": ts(186),
                },
                {
                    "status": "PREPARING",
                    "actor": "Chef Farhan Siddiqui",
                    "role": "kitchen",
                    "message": "Griddling dosas fresh with cultured ghee.",
                    "timestamp": ts(180),
                },
                {
                    "status": "READY_FOR_PICKUP",
                    "actor": "Chef Farhan Siddiqui",
                    "role": "kitchen",
                    "message": "Packed with insulated flask.",
                    "timestamp": ts(172),
                },
                {
                    "status": "OUT_FOR_DELIVERY",
                    "actor": "Arjun Verma",
                    "role": "rider",
                    "message": "Picked up by Arjun Verma (EV Scooter).",
                    "timestamp": ts(168),
                },
                {
                    "status": "DELIVERED",
                    "actor": "Arjun Verma",
                    "role": "rider",
                    "message": "Delivered hot to customer doorstep.",
                    "timestamp": ts(154),
                },
            ],
            "rating": 5,
            "review": "Piping hot dosas and the filter kaapi flask arrived intact. Super fast!",
            "created_at": ts(190),
            "updated_at": ts(154),
        },
    }

    notifications = [
        {
            "notification_id": "ntf_seed_01",
            "order_id": "ord_bb1001",
            "event_type": "ORDER_PREPARING",
            "recipient_role": "customer",
            "recipient_email": "ananya@bytebite.demo",
            "subject": "Byte&Bite | Your order #ord_bb1001 is on the flame!",
            "message": "Chef Matteo Rossi at Forno Rosso is now preparing your Burrata & Pepperoni Pie & Garlic Knots.",
            "channel": "LOCAL_SIMULATED",
            "sns_message_id": "sim-sns-bb1001-prep",
            "topic_arn": SNS_TOPIC_ARN or f"arn:aws:sns:{AWS_REGION}:local-demo:ByteBiteOrderEvents",
            "delivery_status": "SIMULATED_DELIVERED",
            "created_at": ts(11),
        },
        {
            "notification_id": "ntf_seed_02",
            "order_id": "ord_bb1002",
            "event_type": "ORDER_READY_FOR_PICKUP",
            "recipient_role": "rider",
            "recipient_email": "all-available-riders@bytebite.demo",
            "subject": "Byte&Bite Dispatch | Pickup ready at Nizam's Handi",
            "message": "Order #ord_bb1002 is sealed and awaiting rider claim at Nizam's Handi (HAL 2nd Stage). Est. payout ₹50.",
            "channel": "LOCAL_SIMULATED",
            "sns_message_id": "sim-sns-bb1002-ready",
            "topic_arn": SNS_TOPIC_ARN or f"arn:aws:sns:{AWS_REGION}:local-demo:ByteBiteOrderEvents",
            "delivery_status": "SIMULATED_DELIVERED",
            "created_at": ts(5),
        },
        {
            "notification_id": "ntf_seed_03",
            "order_id": "ord_bb1003",
            "event_type": "ORDER_DELIVERED",
            "recipient_role": "customer",
            "recipient_email": "ananya@bytebite.demo",
            "subject": "Byte&Bite | Order #ord_bb1003 delivered — Enjoy!",
            "message": "Arjun Verma dropped off your Tiffin Temple order. Total paid ₹445.68.",
            "channel": "LOCAL_SIMULATED",
            "sns_message_id": "sim-sns-bb1003-done",
            "topic_arn": SNS_TOPIC_ARN or f"arn:aws:sns:{AWS_REGION}:local-demo:ByteBiteOrderEvents",
            "delivery_status": "SIMULATED_DELIVERED",
            "created_at": ts(154),
        },
    ]

    return {
        "meta": {"schema_version": 1, "seeded_at": utc_now_iso()},
        "users": users,
        "restaurants": restaurants,
        "menu_items": menu_items,
        "orders": orders,
        "carts": {},
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Data Layer: LocalDemoStore (Persistent JSON) vs AWSDynamoStore (DynamoDB)
# ---------------------------------------------------------------------------


class LocalDemoStore:
    """Thread-safe persistent JSON datastore stored inside instance/demo_data.json."""

    mode = "demo"

    def __init__(self, file_path: Path):
        self.file_path = file_path
        self._lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        with self._lock:
            if not self.file_path.exists():
                self._write_locked(build_seed_data())
                logger.info("Seeded new local demo datastore at %s", self.file_path)
            else:
                try:
                    data = json.loads(self.file_path.read_text(encoding="utf-8"))
                    if not isinstance(data, dict) or "restaurants" not in data:
                        raise ValueError("Invalid demo datastore structure")
                except Exception as exc:
                    logger.warning("Re-seeding corrupted demo_data.json: %s", exc)
                    self._write_locked(build_seed_data())

    def _read_locked(self) -> Dict[str, Any]:
        return json.loads(self.file_path.read_text(encoding="utf-8"))

    def _write_locked(self, data: Dict[str, Any]) -> None:
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.file_path.parent), suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as tmp_file:
                json.dump(data, tmp_file, indent=2, ensure_ascii=False)
            os.replace(tmp_name, self.file_path)
        finally:
            if os.path.exists(tmp_name):
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass

    # --- Users ---
    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._read_locked()["users"].get(user_id))

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = email.strip().lower()
        with self._lock:
            for u in self._read_locked()["users"].values():
                if u["email"].strip().lower() == target:
                    return copy.deepcopy(u)
        return None

    def list_users(self) -> List[Dict[str, Any]]:
        with self._lock:
            users = list(self._read_locked()["users"].values())
            return sorted(users, key=lambda x: x.get("created_at", ""), reverse=True)

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["users"][user["user_id"]] = copy.deepcopy(user)
            self._write_locked(data)
            return user

    # --- Restaurants ---
    def list_restaurants(self) -> List[Dict[str, Any]]:
        with self._lock:
            rests = list(self._read_locked()["restaurants"].values())
            return sorted(rests, key=lambda r: (-float(r.get("rating", 0)), r["name"]))

    def get_restaurant(self, restaurant_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(
                self._read_locked()["restaurants"].get(restaurant_id)
            )

    def put_restaurant(self, restaurant: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["restaurants"][restaurant["restaurant_id"]] = copy.deepcopy(restaurant)
            self._write_locked(data)
            return restaurant

    # --- Menu Items ---
    def list_menu_items(self, restaurant_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            items = [
                copy.deepcopy(i)
                for i in self._read_locked()["menu_items"].values()
                if i["restaurant_id"] == restaurant_id
            ]
            return sorted(items, key=lambda x: (x.get("category", ""), x["name"]))

    def get_menu_item(
        self, restaurant_id: str, item_id: str
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            item = self._read_locked()["menu_items"].get(item_id)
            if item and item["restaurant_id"] == restaurant_id:
                return copy.deepcopy(item)
            return None

    def put_menu_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["menu_items"][item["item_id"]] = copy.deepcopy(item)
            self._write_locked(data)
            return item

    def delete_menu_item(self, restaurant_id: str, item_id: str) -> bool:
        with self._lock:
            data = self._read_locked()
            item = data["menu_items"].get(item_id)
            if item and item["restaurant_id"] == restaurant_id:
                del data["menu_items"][item_id]
                self._write_locked(data)
                return True
            return False

    # --- Orders ---
    def list_orders(self) -> List[Dict[str, Any]]:
        with self._lock:
            orders = list(self._read_locked()["orders"].values())
            return sorted(
                orders, key=lambda o: o.get("created_at", ""), reverse=True
            )

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._read_locked()["orders"].get(order_id))

    def put_order(self, order: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["orders"][order["order_id"]] = copy.deepcopy(order)
            self._write_locked(data)
            return order

    # --- Carts ---
    def get_cart(self, cart_key: str) -> Dict[str, Any]:
        with self._lock:
            cart = self._read_locked()["carts"].get(cart_key)
            if cart:
                return copy.deepcopy(cart)
            return {
                "cart_key": cart_key,
                "restaurant_id": None,
                "items": [],
                "promo_code": "",
                "tip": 0,
                "updated_at": utc_now_iso(),
            }

    def put_cart(self, cart: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            cart["updated_at"] = utc_now_iso()
            data["carts"][cart["cart_key"]] = copy.deepcopy(cart)
            self._write_locked(data)
            return cart

    # --- Notifications ---
    def list_notifications(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            notifs = list(self._read_locked()["notifications"])
            notifs.sort(key=lambda n: n.get("created_at", ""), reverse=True)
            return copy.deepcopy(notifs[:limit])

    def put_notification(self, notif: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            data = self._read_locked()
            data["notifications"].insert(0, copy.deepcopy(notif))
            # Keep last 250 logs in local demo file
            data["notifications"] = data["notifications"][:250]
            self._write_locked(data)
            return notif


class AWSDynamoStore:
    """Amazon DynamoDB backend using Boto3 default credential provider chain (IAM Role)."""

    mode = "aws"

    def __init__(self, region_name: str, table_map: Dict[str, str]):
        self.region_name = region_name
        self.table_map = table_map
        self.dynamodb = boto3.resource("dynamodb", region_name=region_name)
        self.tables = {
            logical: self.dynamodb.Table(phys) for logical, phys in table_map.items()
        }

    def verify_connection(self) -> Tuple[bool, str]:
        """Lightweight check confirming IAM access to configured DynamoDB tables."""
        try:
            self.tables["restaurants"].load()
            return True, f"Connected to Amazon DynamoDB in {self.region_name}"
        except NoCredentialsError:
            return False, "No AWS credentials or IAM instance profile detected."
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            msg = exc.response.get("Error", {}).get("Message", str(exc))
            return False, f"DynamoDB {code}: {msg}"
        except BotoCoreError as exc:
            return False, f"AWS connection error: {exc}"

    # --- Users ---
    def get_user_by_id(self, user_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["users"].get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def get_user_by_email(self, email: str) -> Optional[Dict[str, Any]]:
        target = email.strip().lower()
        try:
            resp = self.tables["users"].query(
                IndexName="email-index",
                KeyConditionExpression=Key("email").eq(target),
                Limit=1,
            )
            items = resp.get("Items", [])
            if items:
                return from_decimal(items[0])
        except ClientError:
            # Fallback scan if GSI isn't provisioned yet
            resp = self.tables["users"].scan()
            for item in resp.get("Items", []):
                if item.get("email", "").strip().lower() == target:
                    return from_decimal(item)
        return None

    def list_users(self) -> List[Dict[str, Any]]:
        resp = self.tables["users"].scan()
        items = [from_decimal(i) for i in resp.get("Items", [])]
        return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)

    def put_user(self, user: Dict[str, Any]) -> Dict[str, Any]:
        payload = copy.deepcopy(user)
        payload["email"] = payload["email"].strip().lower()
        self.tables["users"].put_item(Item=to_decimal(payload))
        return payload

    # --- Restaurants ---
    def list_restaurants(self) -> List[Dict[str, Any]]:
        resp = self.tables["restaurants"].scan()
        rests = [from_decimal(i) for i in resp.get("Items", [])]
        return sorted(rests, key=lambda r: (-float(r.get("rating", 0)), r["name"]))

    def get_restaurant(self, restaurant_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["restaurants"].get_item(
            Key={"restaurant_id": restaurant_id}
        )
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_restaurant(self, restaurant: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["restaurants"].put_item(Item=to_decimal(restaurant))
        return restaurant

    # --- Menu Items ---
    def list_menu_items(self, restaurant_id: str) -> List[Dict[str, Any]]:
        resp = self.tables["menu_items"].query(
            KeyConditionExpression=Key("restaurant_id").eq(restaurant_id)
        )
        items = [from_decimal(i) for i in resp.get("Items", [])]
        return sorted(items, key=lambda x: (x.get("category", ""), x["name"]))

    def get_menu_item(
        self, restaurant_id: str, item_id: str
    ) -> Optional[Dict[str, Any]]:
        resp = self.tables["menu_items"].get_item(
            Key={"restaurant_id": restaurant_id, "item_id": item_id}
        )
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_menu_item(self, item: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["menu_items"].put_item(Item=to_decimal(item))
        return item

    def delete_menu_item(self, restaurant_id: str, item_id: str) -> bool:
        resp = self.tables["menu_items"].delete_item(
            Key={"restaurant_id": restaurant_id, "item_id": item_id},
            ReturnValues="ALL_OLD",
        )
        return "Attributes" in resp

    # --- Orders ---
    def list_orders(self) -> List[Dict[str, Any]]:
        resp = self.tables["orders"].scan()
        orders = [from_decimal(i) for i in resp.get("Items", [])]
        return sorted(orders, key=lambda o: o.get("created_at", ""), reverse=True)

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        resp = self.tables["orders"].get_item(Key={"order_id": order_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def put_order(self, order: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["orders"].put_item(Item=to_decimal(order))
        return order

    # --- Carts ---
    def get_cart(self, cart_key: str) -> Dict[str, Any]:
        resp = self.tables["carts"].get_item(Key={"cart_key": cart_key})
        item = resp.get("Item")
        if item:
            return from_decimal(item)
        return {
            "cart_key": cart_key,
            "restaurant_id": None,
            "items": [],
            "promo_code": "",
            "tip": 0,
            "updated_at": utc_now_iso(),
        }

    def put_cart(self, cart: Dict[str, Any]) -> Dict[str, Any]:
        cart["updated_at"] = utc_now_iso()
        self.tables["carts"].put_item(Item=to_decimal(cart))
        return cart

    # --- Notifications ---
    def list_notifications(self, limit: int = 50) -> List[Dict[str, Any]]:
        resp = self.tables["notifications"].scan()
        notifs = [from_decimal(i) for i in resp.get("Items", [])]
        notifs.sort(key=lambda n: n.get("created_at", ""), reverse=True)
        return notifs[:limit]

    def put_notification(self, notif: Dict[str, Any]) -> Dict[str, Any]:
        self.tables["notifications"].put_item(Item=to_decimal(notif))
        return notif


# ---------------------------------------------------------------------------
# Notification Service (Amazon SNS + Local Simulator)
# ---------------------------------------------------------------------------


class NotificationService:
    """Publishes real Amazon SNS messages in AWS mode, or simulates locally."""

    def __init__(self, store: Any, mode: str, region_name: str, topic_arn: str):
        self.store = store
        self.mode = mode
        self.region_name = region_name
        self.topic_arn = topic_arn
        self.sns_client = None
        if self.mode == "aws" and self.topic_arn:
            self.sns_client = boto3.client("sns", region_name=region_name)

    def publish_event(
        self,
        *,
        event_type: str,
        subject: str,
        message: str,
        recipient_role: str,
        recipient_email: str,
        order_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        notif_id = make_id("ntf")
        created_at = utc_now_iso()
        sns_msg_id = None
        channel = "LOCAL_SIMULATED"
        delivery_status = "SIMULATED_DELIVERED"
        topic_ref = (
            self.topic_arn
            or f"arn:aws:sns:{self.region_name}:local-demo:ByteBiteOrderEvents"
        )

        if self.mode == "aws" and self.sns_client and self.topic_arn:
            try:
                structured_payload = {
                    "default": message,
                    "event_type": event_type,
                    "order_id": order_id,
                    "recipient_role": recipient_role,
                    "timestamp": created_at,
                    "metadata": metadata or {},
                }
                resp = self.sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=subject[:100],
                    Message=json.dumps(structured_payload),
                    MessageStructure="json",
                    MessageAttributes={
                        "event_type": {
                            "DataType": "String",
                            "StringValue": event_type,
                        },
                        "recipient_role": {
                            "DataType": "String",
                            "StringValue": recipient_role,
                        },
                    },
                )
                sns_msg_id = resp.get("MessageId")
                channel = "SNS"
                delivery_status = "PUBLISHED"
                logger.info("SNS published %s -> %s", event_type, sns_msg_id)
            except (ClientError, NoCredentialsError, BotoCoreError) as exc:
                sns_msg_id = f"sns-err-{uuid.uuid4().hex[:8]}"
                channel = "SNS"
                delivery_status = f"FAILED: {exc}"
                logger.error("Amazon SNS publish failed for %s: %s", event_type, exc)
        else:
            sns_msg_id = f"sim-sns-{uuid.uuid4().hex[:10]}"
            logger.info(
                "[SNS SIM] %s | To:%s (%s) | %s",
                event_type,
                recipient_role,
                recipient_email,
                subject,
            )

        record = {
            "notification_id": notif_id,
            "order_id": order_id,
            "event_type": event_type,
            "recipient_role": recipient_role,
            "recipient_email": recipient_email,
            "subject": subject,
            "message": message,
            "channel": channel,
            "sns_message_id": sns_msg_id,
            "topic_arn": topic_ref,
            "delivery_status": delivery_status,
            "created_at": created_at,
        }
        try:
            self.store.put_notification(record)
        except Exception as exc:
            logger.error("Failed to log notification record: %s", exc)
        return record


# ---------------------------------------------------------------------------
# Initialize Flask App & Select Runtime Mode
# ---------------------------------------------------------------------------


def initialize_backend() -> Tuple[Any, NotificationService, str, str]:
    if APP_MODE_CONFIG == "demo":
        demo = LocalDemoStore(DEMO_DATA_PATH)
        notif = NotificationService(demo, "demo", AWS_REGION, SNS_TOPIC_ARN)
        return demo, notif, "demo", "Explicitly configured via APP_MODE=demo (persistent local JSON store)."

    if APP_MODE_CONFIG == "aws":
        aws_store = AWSDynamoStore(AWS_REGION, TABLE_CONFIG)
        ok, msg = aws_store.verify_connection()
        if not ok:
            logger.error("APP_MODE=aws requested but check failed: %s", msg)
            raise RuntimeError(f"AWS mode initialization failed: {msg}")
        notif = NotificationService(aws_store, "aws", AWS_REGION, SNS_TOPIC_ARN)
        return aws_store, notif, "aws", msg

    # APP_MODE=auto: probe AWS only if credentials/resources appear configured
    has_env_hint = bool(os.environ.get("SNS_TOPIC_ARN") or os.environ.get("AWS_EXECUTION_ENV") or os.environ.get("DYNAMODB_ORDERS_TABLE"))
    if has_env_hint:
        aws_store = AWSDynamoStore(AWS_REGION, TABLE_CONFIG)
        ok, msg = aws_store.verify_connection()
        if ok:
            notif = NotificationService(aws_store, "aws", AWS_REGION, SNS_TOPIC_ARN)
            return aws_store, notif, "aws", msg
        reason = f"AWS unavailable ({msg}) — running safely in Local Demo Mode."
    else:
        reason = "No AWS resources configured in environment — running in Local Demo Mode with persistent storage."

    demo = LocalDemoStore(DEMO_DATA_PATH)
    notif = NotificationService(demo, "demo", AWS_REGION, SNS_TOPIC_ARN)
    return demo, notif, "demo", reason


app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=7)

store, notifier, RUNTIME_MODE, RUNTIME_REASON = initialize_backend()
logger.info("Byte&Bite started in [%s] mode: %s", RUNTIME_MODE.upper(), RUNTIME_REASON)


# ---------------------------------------------------------------------------
# Auth & Request Context Helpers
# ---------------------------------------------------------------------------


def get_cart_key() -> str:
    if g.user:
        return f"user:{g.user['user_id']}"
    guest_id = session.get("guest_cart_id")
    if not guest_id:
        guest_id = f"guest:{uuid.uuid4().hex[:14]}"
        session["guest_cart_id"] = guest_id
    return guest_id


@app.before_request
def load_current_user() -> None:
    uid = session.get("user_id")
    g.user = None
    if uid:
        try:
            g.user = store.get_user_by_id(uid)
            if not g.user:
                session.pop("user_id", None)
        except Exception as exc:
            logger.error("Error loading session user %s: %s", uid, exc)
            g.user = None


@app.context_processor
def inject_globals() -> Dict[str, Any]:
    return {
        "current_user": safe_user(g.user),
        "runtime_mode": RUNTIME_MODE,
        "runtime_reason": RUNTIME_REASON,
        "aws_region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
        "promo_codes": list(PROMO_CODES.values()),
    }


def login_required(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if not g.user:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required. Please sign in."}), 401
            return redirect(url_for("auth_page", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def roles_required(*roles: str):
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            if not g.user:
                if request.path.startswith("/api/"):
                    return jsonify({"error": "Authentication required."}), 401
                return redirect(url_for("auth_page", next=request.path))
            if g.user["role"] not in roles:
                if request.path.startswith("/api/"):
                    return (
                        jsonify(
                            {
                                "error": f"Access denied. Requires role: {', '.join(roles)}."
                            }
                        ),
                        403,
                    )
                return redirect(url_for("auth_page", next=request.path, required=",".join(roles)))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


def json_error(message: str, status: int = 400):
    return jsonify({"error": message}), status


def merge_guest_cart_into_user(guest_key: Optional[str], user_id: str) -> None:
    if not guest_key:
        return
    try:
        guest_cart = store.get_cart(guest_key)
        if not guest_cart.get("items"):
            return
        user_key = f"user:{user_id}"
        user_cart = store.get_cart(user_key)
        if not user_cart.get("items"):
            guest_cart["cart_key"] = user_key
            store.put_cart(guest_cart)
        # Clear guest cart
        store.put_cart(
            {
                "cart_key": guest_key,
                "restaurant_id": None,
                "items": [],
                "promo_code": "",
                "tip": 0,
            }
        )
    except Exception as exc:
        logger.warning("Cart merge skipped: %s", exc)


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------


@app.route("/favicon.ico")
def favicon():
    return ("", 204)


@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return json_error("Requested API resource was not found.", 404)
    return (
        render_template(
            "index.html",
            error_banner="The page you requested could not be found.",
            restaurants=store.list_restaurants()[:5],
            highlights=[],
            recent_notifs=[],
            stats={"restaurants": len(store.list_restaurants()), "orders": len(store.list_orders()), "avg_delivery_mins": 26, "avg_rating": 4.8},
        ),
        404,
    )


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Unhandled server error: %s", err)
    if request.path.startswith("/api/"):
        return json_error("An unexpected server error occurred.", 500)
    return (
        render_template(
            "index.html",
            error_banner="Something went wrong. Please try again.",
            restaurants=[],
            highlights=[],
            recent_notifs=[],
            stats={"restaurants": 0, "orders": 0, "avg_delivery_mins": 0, "avg_rating": 0},
        ),
        500,
    )


@app.errorhandler(ClientError)
def handle_aws_client_error(err):
    code = err.response.get("Error", {}).get("Code", "AWSClientError")
    msg = err.response.get("Error", {}).get("Message", str(err))
    logger.error("AWS ClientError %s: %s", code, msg)
    return json_error(f"AWS service error ({code}): {msg}", 502)


# ---------------------------------------------------------------------------
# HTML Page Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    restaurants = store.list_restaurants()
    featured = [r for r in restaurants if r.get("featured")][:5]
    # Pick top bestseller highlights across restaurants
    highlights = []
    for rest in featured:
        items = store.list_menu_items(rest["restaurant_id"])
        best = next((i for i in items if i.get("is_bestseller") and i.get("is_available")), None)
        if best:
            highlights.append({**best, "restaurant_name": rest["name"], "delivery_time_mins": rest["delivery_time_mins"]})
    recent_notifs = store.list_notifications(limit=4)
    orders_count = len(store.list_orders())
    return render_template(
        "index.html",
        restaurants=featured,
        highlights=highlights[:4],
        recent_notifs=recent_notifs,
        stats={
            "restaurants": len(restaurants),
            "orders": orders_count,
            "avg_delivery_mins": round(
                sum(r.get("delivery_time_mins", 25) for r in restaurants) / max(len(restaurants), 1)
            ),
            "avg_rating": round(
                sum(float(r.get("rating", 4.5)) for r in restaurants) / max(len(restaurants), 1), 1
            ),
        },
    )


@app.route("/restaurants")
def restaurants_page():
    q = (request.args.get("q") or "").strip().lower()
    cuisine = (request.args.get("cuisine") or "").strip().lower()
    veg_only = request.args.get("veg") == "1"
    sort_by = request.args.get("sort") or "rating"

    all_rests = store.list_restaurants()
    cuisines = sorted({r["cuisine"] for r in all_rests})

    filtered = []
    for r in all_rests:
        if q and q not in r["name"].lower() and q not in r["cuisine"].lower() and q not in r.get("tagline", "").lower():
            continue
        if cuisine and cuisine not in r["cuisine"].lower():
            continue
        if veg_only and not r.get("is_veg_friendly"):
            continue
        filtered.append(r)

    if sort_by == "time":
        filtered.sort(key=lambda r: r.get("delivery_time_mins", 30))
    elif sort_by == "fee":
        filtered.sort(key=lambda r: r.get("delivery_fee", 40))
    else:
        filtered.sort(key=lambda r: -float(r.get("rating", 0)))

    return render_template(
        "restaurants.html",
        restaurants=filtered,
        cuisines=cuisines,
        active_q=request.args.get("q", ""),
        active_cuisine=request.args.get("cuisine", ""),
        active_veg=veg_only,
        active_sort=sort_by,
    )


@app.route("/restaurant/<restaurant_id>")
def restaurant_detail_page(restaurant_id: str):
    restaurant = store.get_restaurant(restaurant_id)
    if not restaurant:
        abort(404)
    menu_items = store.list_menu_items(restaurant_id)
    categories: Dict[str, List[Dict[str, Any]]] = {}
    for item in menu_items:
        categories.setdefault(item.get("category", "Mains"), []).append(item)
    return render_template(
        "restaurant_detail.html",
        restaurant=restaurant,
        categories=categories,
        total_items=len(menu_items),
    )


@app.route("/checkout")
def checkout_page():
    return render_template("checkout.html")


@app.route("/orders")
@login_required
def orders_page():
    all_orders = store.list_orders()
    if g.user["role"] == "customer":
        my_orders = [o for o in all_orders if o["customer_id"] == g.user["user_id"]]
    elif g.user["role"] == "kitchen":
        my_orders = [o for o in all_orders if o["restaurant_id"] == g.user.get("restaurant_id")]
    elif g.user["role"] == "rider":
        my_orders = [o for o in all_orders if o.get("rider_id") == g.user["user_id"]]
    else:
        my_orders = all_orders
    return render_template("orders.html", orders=my_orders)


@app.route("/track/<order_id>")
def track_order_page(order_id: str):
    order = store.get_order(order_id)
    if not order:
        abort(404)
    restaurant = store.get_restaurant(order["restaurant_id"])
    return render_template("track_order.html", order=order, restaurant=restaurant)


@app.route("/kitchen")
@roles_required("kitchen", "admin")
def kitchen_page():
    restaurants = store.list_restaurants()
    target_rest_id = request.args.get("restaurant_id") or g.user.get("restaurant_id")
    if g.user["role"] == "kitchen" and g.user.get("restaurant_id"):
        target_rest_id = g.user["restaurant_id"]
    if not target_rest_id and restaurants:
        target_rest_id = restaurants[0]["restaurant_id"]
    restaurant = store.get_restaurant(target_rest_id) if target_rest_id else None
    return render_template(
        "kitchen.html",
        restaurant=restaurant,
        all_restaurants=restaurants if g.user["role"] == "admin" else ([restaurant] if restaurant else []),
    )


@app.route("/rider")
@roles_required("rider", "admin")
def rider_page():
    return render_template("rider.html")


@app.route("/admin")
@roles_required("admin")
def admin_page():
    return render_template("admin.html")


@app.route("/auth")
def auth_page():
    next_url = request.args.get("next", "/")
    required_roles = request.args.get("required", "")
    restaurants = store.list_restaurants()
    return render_template(
        "auth.html",
        next_url=next_url,
        required_roles=required_roles,
        restaurants=restaurants,
    )


# ---------------------------------------------------------------------------
# REST API: Authentication
# ---------------------------------------------------------------------------


@app.route("/api/auth/me")
def api_auth_me():
    return jsonify(
        {
            "authenticated": bool(g.user),
            "user": safe_user(g.user),
            "mode": RUNTIME_MODE,
        }
    )


@app.route("/api/auth/register", methods=["POST"])
def api_auth_register():
    payload = request.get_json(silent=True) or {}
    name = (payload.get("name") or "").strip()
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""
    phone = (payload.get("phone") or "").strip()
    role = (payload.get("role") or "customer").strip().lower()
    address = (payload.get("address") or "").strip()
    restaurant_id = payload.get("restaurant_id") or None
    vehicle_type = (payload.get("vehicle_type") or "Electric Scooter").strip()

    if len(name) < 2:
        return json_error("Please enter your full name (at least 2 characters).")
    if not validate_email(email):
        return json_error("Please enter a valid email address.")
    if len(password) < 6:
        return json_error("Password must be at least 6 characters long.")
    if role not in {"customer", "kitchen", "rider"}:
        return json_error("Invalid account role selected.")
    if store.get_user_by_email(email):
        return json_error("An account with this email already exists.", 409)

    if role == "kitchen":
        if not restaurant_id or not store.get_restaurant(restaurant_id):
            rests = store.list_restaurants()
            restaurant_id = rests[0]["restaurant_id"] if rests else None

    guest_key = session.get("guest_cart_id")
    user = {
        "user_id": make_id("usr"),
        "name": name,
        "email": email,
        "phone": phone or "+91 90000 00000",
        "role": role,
        "password_hash": generate_password_hash(password),
        "address": address or "Bengaluru, India",
        "restaurant_id": restaurant_id if role == "kitchen" else None,
        "is_available": True,
        "vehicle_type": vehicle_type if role == "rider" else None,
        "created_at": utc_now_iso(),
    }
    store.put_user(user)
    session.permanent = True
    session["user_id"] = user["user_id"]
    merge_guest_cart_into_user(guest_key, user["user_id"])

    notifier.publish_event(
        event_type="USER_REGISTERED",
        subject=f"Byte&Bite | Welcome {name} ({role.title()})",
        message=f"New {role} account registered for {email}.",
        recipient_role=role,
        recipient_email=email,
    )

    return jsonify({"user": safe_user(user), "message": "Account created successfully."}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_auth_login():
    payload = request.get_json(silent=True) or {}
    email = (payload.get("email") or "").strip().lower()
    password = payload.get("password") or ""

    if not email or not password:
        return json_error("Email and password are required.")

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user["password_hash"], password):
        return json_error("Invalid email or password.", 401)

    guest_key = session.get("guest_cart_id")
    session.permanent = True
    session["user_id"] = user["user_id"]
    merge_guest_cart_into_user(guest_key, user["user_id"])

    redirect_map = {
        "customer": "/restaurants",
        "kitchen": "/kitchen",
        "rider": "/rider",
        "admin": "/admin",
    }
    return jsonify(
        {
            "user": safe_user(user),
            "redirect": redirect_map.get(user["role"], "/"),
            "message": f"Welcome back, {user['name']}!",
        }
    )


@app.route("/api/auth/logout", methods=["POST"])
def api_auth_logout():
    session.pop("user_id", None)
    return jsonify({"message": "Signed out successfully."})


# ---------------------------------------------------------------------------
# REST API: Restaurants & Menu CRUD
# ---------------------------------------------------------------------------


@app.route("/api/restaurants")
def api_list_restaurants():
    q = (request.args.get("q") or "").strip().lower()
    cuisine = (request.args.get("cuisine") or "").strip().lower()
    veg_only = request.args.get("veg") == "1"
    restaurants = store.list_restaurants()
    result = []
    for r in restaurants:
        if q and q not in r["name"].lower() and q not in r["cuisine"].lower():
            continue
        if cuisine and cuisine not in r["cuisine"].lower():
            continue
        if veg_only and not r.get("is_veg_friendly"):
            continue
        result.append(r)
    return jsonify({"restaurants": result, "count": len(result)})


@app.route("/api/restaurants/<restaurant_id>")
def api_get_restaurant(restaurant_id: str):
    restaurant = store.get_restaurant(restaurant_id)
    if not restaurant:
        return json_error("Restaurant not found.", 404)
    menu = store.list_menu_items(restaurant_id)
    return jsonify({"restaurant": restaurant, "menu": menu})


@app.route("/api/restaurants", methods=["POST"])
@roles_required("admin")
def api_create_restaurant():
    payload = request.get_json(silent=True) or {}
    name = (payload.get("name") or "").strip()
    cuisine = (payload.get("cuisine") or "").strip()
    if not name or not cuisine:
        return json_error("Restaurant name and cuisine are required.")

    rest = {
        "restaurant_id": make_id("rst"),
        "name": name,
        "cuisine": cuisine,
        "tagline": (payload.get("tagline") or "Freshly crafted meals delivered fast").strip(),
        "description": (payload.get("description") or "").strip(),
        "address": (payload.get("address") or "Bengaluru").strip(),
        "rating": 4.5,
        "review_count": 0,
        "delivery_time_mins": int(payload.get("delivery_time_mins") or 28),
        "delivery_fee": float(payload.get("delivery_fee") or 35),
        "min_order": float(payload.get("min_order") or 199),
        "is_open": True,
        "is_veg_friendly": bool(payload.get("is_veg_friendly", True)),
        "featured": bool(payload.get("featured", False)),
        "image_url": payload.get("image_url") or "/static/images/rest_pizza.jpg",
        "owner_user_id": payload.get("owner_user_id") or g.user["user_id"],
        "created_at": utc_now_iso(),
    }
    store.put_restaurant(rest)
    return jsonify({"restaurant": rest, "message": "Restaurant added."}), 201


@app.route("/api/restaurants/<restaurant_id>", methods=["PATCH"])
@roles_required("kitchen", "admin")
def api_update_restaurant(restaurant_id: str):
    rest = store.get_restaurant(restaurant_id)
    if not rest:
        return json_error("Restaurant not found.", 404)
    if g.user["role"] == "kitchen" and g.user.get("restaurant_id") != restaurant_id:
        return json_error("You can only manage your assigned restaurant.", 403)

    payload = request.get_json(silent=True) or {}
    for field in ("is_open", "tagline", "delivery_time_mins", "delivery_fee", "min_order"):
        if field in payload:
            rest[field] = payload[field]
    store.put_restaurant(rest)

    notifier.publish_event(
        event_type="RESTAURANT_STATUS_UPDATED",
        subject=f"Byte&Bite | {rest['name']} is now {'OPEN' if rest['is_open'] else 'PAUSED'}",
        message=f"{g.user['name']} updated operational state for {rest['name']}.",
        recipient_role="admin",
        recipient_email="ops@bytebite.demo",
    )
    return jsonify({"restaurant": rest, "message": "Restaurant updated."})


@app.route("/api/restaurants/<restaurant_id>/menu")
def api_list_menu(restaurant_id: str):
    if not store.get_restaurant(restaurant_id):
        return json_error("Restaurant not found.", 404)
    return jsonify({"items": store.list_menu_items(restaurant_id)})


@app.route("/api/restaurants/<restaurant_id>/menu", methods=["POST"])
@roles_required("kitchen", "admin")
def api_create_menu_item(restaurant_id: str):
    rest = store.get_restaurant(restaurant_id)
    if not rest:
        return json_error("Restaurant not found.", 404)
    if g.user["role"] == "kitchen" and g.user.get("restaurant_id") != restaurant_id:
        return json_error("You can only manage menu items for your restaurant.", 403)

    payload = request.get_json(silent=True) or {}
    name = (payload.get("name") or "").strip()
    category = (payload.get("category") or "Signature Mains").strip()
    try:
        price = round(float(payload.get("price", 0)), 2)
    except (ValueError, TypeError):
        return json_error("Price must be a valid number.")

    if len(name) < 2:
        return json_error("Dish name is required.")
    if price <= 0 or price > 10000:
        return json_error("Price must be between ₹1 and ₹10,000.")

    item = {
        "restaurant_id": restaurant_id,
        "item_id": make_id("itm"),
        "name": name,
        "category": category,
        "description": (payload.get("description") or "").strip(),
        "price": price,
        "is_veg": bool(payload.get("is_veg", True)),
        "is_available": bool(payload.get("is_available", True)),
        "is_bestseller": bool(payload.get("is_bestseller", False)),
        "prep_time_mins": int(payload.get("prep_time_mins") or 15),
        "calories": int(payload.get("calories") or 420),
        "image_url": rest["image_url"],
        "updated_at": utc_now_iso(),
    }
    store.put_menu_item(item)

    notifier.publish_event(
        event_type="MENU_ITEM_UPDATED",
        subject=f"Byte&Bite Menu | Added '{item['name']}' at {rest['name']}",
        message=f"{g.user['name']} added {item['name']} (₹{price}) to {rest['name']}.",
        recipient_role="admin",
        recipient_email="ops@bytebite.demo",
    )
    return jsonify({"item": item, "message": f"Added {item['name']} to menu."}), 201


@app.route("/api/restaurants/<restaurant_id>/menu/<item_id>", methods=["PUT", "PATCH"])
@roles_required("kitchen", "admin")
def api_update_menu_item(restaurant_id: str, item_id: str):
    rest = store.get_restaurant(restaurant_id)
    if not rest:
        return json_error("Restaurant not found.", 404)
    if g.user["role"] == "kitchen" and g.user.get("restaurant_id") != restaurant_id:
        return json_error("You can only edit menu items for your restaurant.", 403)

    item = store.get_menu_item(restaurant_id, item_id)
    if not item:
        return json_error("Menu item not found.", 404)

    payload = request.get_json(silent=True) or {}
    if "name" in payload and len(str(payload["name"]).strip()) >= 2:
        item["name"] = str(payload["name"]).strip()
    if "category" in payload:
        item["category"] = str(payload["category"]).strip() or "Mains"
    if "description" in payload:
        item["description"] = str(payload["description"]).strip()
    if "price" in payload:
        try:
            price = round(float(payload["price"]), 2)
            if price <= 0:
                return json_error("Price must be positive.")
            item["price"] = price
        except (ValueError, TypeError):
            return json_error("Invalid price value.")
    for bfield in ("is_veg", "is_available", "is_bestseller"):
        if bfield in payload:
            item[bfield] = bool(payload[bfield])
    if "prep_time_mins" in payload:
        item["prep_time_mins"] = max(1, int(payload["prep_time_mins"]))
    if "calories" in payload:
        item["calories"] = max(0, int(payload["calories"]))

    item["updated_at"] = utc_now_iso()
    store.put_menu_item(item)
    return jsonify({"item": item, "message": f"Updated {item['name']}."})


@app.route("/api/restaurants/<restaurant_id>/menu/<item_id>", methods=["DELETE"])
@roles_required("kitchen", "admin")
def api_delete_menu_item(restaurant_id: str, item_id: str):
    if g.user["role"] == "kitchen" and g.user.get("restaurant_id") != restaurant_id:
        return json_error("You can only delete items from your restaurant.", 403)
    deleted = store.delete_menu_item(restaurant_id, item_id)
    if not deleted:
        return json_error("Menu item not found.", 404)
    return jsonify({"message": "Menu item deleted."})


# ---------------------------------------------------------------------------
# REST API: Cart
# ---------------------------------------------------------------------------


def serialize_cart_response(cart: Dict[str, Any]):
    rest = (
        store.get_restaurant(cart["restaurant_id"])
        if cart.get("restaurant_id")
        else None
    )
    return jsonify({"cart": compute_cart_totals(cart, rest)})


@app.route("/api/cart")
def api_get_cart():
    cart = store.get_cart(get_cart_key())
    return serialize_cart_response(cart)


@app.route("/api/cart/items", methods=["POST"])
def api_add_cart_item():
    payload = request.get_json(silent=True) or {}
    restaurant_id = (payload.get("restaurant_id") or "").strip()
    item_id = (payload.get("item_id") or "").strip()
    notes = (payload.get("notes") or "").strip()[:160]
    replace = bool(payload.get("replace", False))
    try:
        qty = int(payload.get("qty", 1))
    except (ValueError, TypeError):
        qty = 1
    qty = max(1, min(qty, 20))

    rest = store.get_restaurant(restaurant_id)
    if not rest:
        return json_error("Restaurant not found.", 404)
    if not rest.get("is_open", True):
        return json_error(f"{rest['name']} is currently paused and not accepting orders.", 400)

    menu_item = store.get_menu_item(restaurant_id, item_id)
    if not menu_item:
        return json_error("Menu item not found.", 404)
    if not menu_item.get("is_available", True):
        return json_error(f"{menu_item['name']} is currently sold out.", 400)

    cart_key = get_cart_key()
    cart = store.get_cart(cart_key)

    if cart.get("items") and cart.get("restaurant_id") != restaurant_id:
        if not replace:
            other_rest = store.get_restaurant(cart["restaurant_id"])
            return (
                jsonify(
                    {
                        "error": f"Your cart contains dishes from {other_rest['name'] if other_rest else 'another restaurant'}. Replace cart to order from {rest['name']}?",
                        "conflict": True,
                        "current_restaurant": other_rest["name"] if other_rest else "",
                        "new_restaurant": rest["name"],
                    }
                ),
                409,
            )
        cart["items"] = []
        cart["promo_code"] = ""

    cart["restaurant_id"] = restaurant_id
    existing = next((i for i in cart["items"] if i["item_id"] == item_id), None)
    if existing:
        existing["qty"] = min(20, int(existing["qty"]) + qty)
        if notes:
            existing["notes"] = notes
    else:
        cart["items"].append(
            {
                "item_id": item_id,
                "name": menu_item["name"],
                "price": float(menu_item["price"]),
                "is_veg": bool(menu_item.get("is_veg", True)),
                "qty": qty,
                "notes": notes,
            }
        )
    store.put_cart(cart)
    return serialize_cart_response(cart)


@app.route("/api/cart/items/<item_id>", methods=["PATCH"])
def api_update_cart_item(item_id: str):
    payload = request.get_json(silent=True) or {}
    cart = store.get_cart(get_cart_key())
    existing = next((i for i in cart["items"] if i["item_id"] == item_id), None)
    if not existing:
        return json_error("Item not found in cart.", 404)

    if "qty" in payload:
        qty = int(payload["qty"])
        if qty <= 0:
            cart["items"] = [i for i in cart["items"] if i["item_id"] != item_id]
        else:
            existing["qty"] = min(qty, 20)
    if "notes" in payload:
        existing["notes"] = str(payload["notes"]).strip()[:160]

    if not cart["items"]:
        cart["restaurant_id"] = None
        cart["promo_code"] = ""
        cart["tip"] = 0

    store.put_cart(cart)
    return serialize_cart_response(cart)


@app.route("/api/cart/items/<item_id>", methods=["DELETE"])
def api_delete_cart_item(item_id: str):
    cart = store.get_cart(get_cart_key())
    cart["items"] = [i for i in cart["items"] if i["item_id"] != item_id]
    if not cart["items"]:
        cart["restaurant_id"] = None
        cart["promo_code"] = ""
        cart["tip"] = 0
    store.put_cart(cart)
    return serialize_cart_response(cart)


@app.route("/api/cart", methods=["DELETE"])
def api_clear_cart():
    cart = {
        "cart_key": get_cart_key(),
        "restaurant_id": None,
        "items": [],
        "promo_code": "",
        "tip": 0,
    }
    store.put_cart(cart)
    return serialize_cart_response(cart)


@app.route("/api/cart/promo", methods=["POST"])
def api_apply_promo():
    payload = request.get_json(silent=True) or {}
    cart = store.get_cart(get_cart_key())

    if "tip" in payload:
        try:
            cart["tip"] = round(max(0.0, min(float(payload["tip"]), 500.0)), 2)
        except (ValueError, TypeError):
            pass

    if "code" in payload:
        code = (payload.get("code") or "").strip().upper()
        if not code:
            cart["promo_code"] = ""
        else:
            rule = PROMO_CODES.get(code)
            if not rule:
                return json_error(f"Promo code '{code}' is not valid.")
            subtotal = sum(float(i["price"]) * int(i["qty"]) for i in cart["items"])
            if subtotal < rule["min_order"]:
                return json_error(
                    f"Code {code} requires a minimum order of ₹{rule['min_order']}."
                )
            cart["promo_code"] = code

    store.put_cart(cart)
    return serialize_cart_response(cart)


# ---------------------------------------------------------------------------
# REST API: Orders & Real-Time Lifecycle
# ---------------------------------------------------------------------------


@app.route("/api/orders", methods=["POST"])
@login_required
def api_place_order():
    payload = request.get_json(silent=True) or {}
    cart_key = get_cart_key()
    cart = store.get_cart(cart_key)

    if not cart.get("items") or not cart.get("restaurant_id"):
        return json_error("Your cart is empty. Add items before checking out.")

    rest = store.get_restaurant(cart["restaurant_id"])
    if not rest:
        return json_error("Selected restaurant is no longer available.", 404)
    if not rest.get("is_open", True):
        return json_error(f"{rest['name']} is currently closed.")

    address = (payload.get("delivery_address") or g.user.get("address") or "").strip()
    if len(address) < 8:
        return json_error("Please enter a complete delivery address.")

    instructions = (payload.get("delivery_instructions") or "").strip()[:240]
    payment_method = (payload.get("payment_method") or "UPI (Simulated)").strip()
    phone = (payload.get("phone") or g.user.get("phone") or "").strip()

    if "tip" in payload:
        try:
            cart["tip"] = round(max(0.0, min(float(payload["tip"]), 500.0)), 2)
        except (ValueError, TypeError):
            pass

    totals = compute_cart_totals(cart, rest)
    now_iso = utc_now_iso()
    order_id = f"ord_{uuid.uuid4().hex[:8]}"

    order = {
        "order_id": order_id,
        "customer_id": g.user["user_id"],
        "customer_name": g.user["name"],
        "customer_email": g.user["email"],
        "customer_phone": phone,
        "restaurant_id": rest["restaurant_id"],
        "restaurant_name": rest["name"],
        "rider_id": None,
        "rider_name": None,
        "items": copy.deepcopy(cart["items"]),
        "subtotal": totals["subtotal"],
        "delivery_fee": totals["delivery_fee"],
        "discount": totals["discount"],
        "tax": totals["tax"],
        "tip": totals["tip"],
        "total": totals["total"],
        "promo_code": totals["promo_code"],
        "delivery_address": address,
        "delivery_instructions": instructions,
        "payment_method": payment_method,
        "payment_status": "PAID" if "Cash" not in payment_method else "COD",
        "status": "PLACED",
        "timeline": [
            {
                "status": "PLACED",
                "actor": g.user["name"],
                "role": g.user["role"],
                "message": f"Order placed ({payment_method}). Waiting for {rest['name']} kitchen confirmation.",
                "timestamp": now_iso,
            }
        ],
        "rating": None,
        "review": None,
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    store.put_order(order)

    # Clear cart after successful order persistence
    store.put_cart(
        {
            "cart_key": cart_key,
            "restaurant_id": None,
            "items": [],
            "promo_code": "",
            "tip": 0,
        }
    )

    notifier.publish_event(
        event_type="ORDER_PLACED",
        subject=f"Byte&Bite | Order #{order_id} confirmed!",
        message=f"{g.user['name']} placed an order of ₹{totals['total']:.2f} at {rest['name']} ({totals['item_count']} items).",
        recipient_role="kitchen",
        recipient_email=f"kitchen@{rest['restaurant_id']}.demo",
        order_id=order_id,
        metadata={"restaurant_id": rest["restaurant_id"], "total": totals["total"]},
    )
    notifier.publish_event(
        event_type="ORDER_CONFIRMATION",
        subject=f"Byte&Bite | Receipt for #{order_id}",
        message=f"Thank you {g.user['name']}! Your order from {rest['name']} is received. Track live updates anytime.",
        recipient_role="customer",
        recipient_email=g.user["email"],
        order_id=order_id,
    )

    return jsonify({"order": order, "message": "Order placed successfully!"}), 201


@app.route("/api/orders")
@login_required
def api_list_orders():
    status_filter = (request.args.get("status") or "").strip().upper()
    rest_filter = (request.args.get("restaurant_id") or "").strip()
    orders = store.list_orders()

    if g.user["role"] == "customer":
        orders = [o for o in orders if o["customer_id"] == g.user["user_id"]]
    elif g.user["role"] == "kitchen":
        assigned = g.user.get("restaurant_id")
        orders = [o for o in orders if o["restaurant_id"] == assigned]
    elif g.user["role"] == "rider":
        scope = request.args.get("scope", "mine")
        if scope == "available":
            orders = [
                o
                for o in orders
                if o["status"] == "READY_FOR_PICKUP" and not o.get("rider_id")
            ]
        elif scope == "all":
            orders = [
                o
                for o in orders
                if o.get("rider_id") == g.user["user_id"]
                or (o["status"] == "READY_FOR_PICKUP" and not o.get("rider_id"))
            ]
        else:
            orders = [o for o in orders if o.get("rider_id") == g.user["user_id"]]
    elif g.user["role"] == "admin" and rest_filter:
        orders = [o for o in orders if o["restaurant_id"] == rest_filter]

    if status_filter:
        orders = [o for o in orders if o["status"] == status_filter]

    return jsonify({"orders": orders, "count": len(orders)})


@app.route("/api/orders/<order_id>")
def api_get_order(order_id: str):
    order = store.get_order(order_id)
    if not order:
        return json_error("Order not found.", 404)
    rest = store.get_restaurant(order["restaurant_id"])
    notifs = [
        n for n in store.list_notifications(limit=60) if n.get("order_id") == order_id
    ]
    return jsonify({"order": order, "restaurant": rest, "notifications": notifs})


@app.route("/api/orders/<order_id>/status", methods=["PATCH"])
@roles_required("kitchen", "rider", "admin")
def api_update_order_status(order_id: str):
    order = store.get_order(order_id)
    if not order:
        return json_error("Order not found.", 404)

    payload = request.get_json(silent=True) or {}
    new_status = (payload.get("status") or "").strip().upper()
    note = (payload.get("note") or "").strip()

    if new_status not in ORDER_STATUSES:
        return json_error(f"Invalid order status: {new_status}")

    role = g.user["role"]
    if role == "kitchen":
        if order["restaurant_id"] != g.user.get("restaurant_id"):
            return json_error("Order belongs to a different restaurant.", 403)
        if new_status not in {"ACCEPTED", "PREPARING", "READY_FOR_PICKUP", "CANCELLED"}:
            return json_error("Kitchen can only set Accepted, Preparing, Ready, or Cancelled.", 403)
    elif role == "rider":
        if order.get("rider_id") and order["rider_id"] != g.user["user_id"]:
            return json_error("This delivery is assigned to another rider.", 403)
        if new_status not in {"OUT_FOR_DELIVERY", "DELIVERED"}:
            return json_error("Rider can only mark Out for Delivery or Delivered.", 403)

    current_status = order["status"]
    if new_status != current_status and new_status not in ALLOWED_TRANSITIONS.get(current_status, set()):
        return json_error(
            f"Cannot transition order from {current_status} to {new_status}."
        )

    default_messages = {
        "ACCEPTED": f"Accepted by {order['restaurant_name']} kitchen team.",
        "PREPARING": f"Chefs are actively cooking your order at {order['restaurant_name']}.",
        "READY_FOR_PICKUP": f"Order packed and sealed! Dispatched to nearby riders.",
        "OUT_FOR_DELIVERY": f"Picked up by {g.user['name']} and heading your way.",
        "DELIVERED": f"Delivered safely to customer doorstep by {g.user['name']}.",
        "CANCELLED": f"Order cancelled by {g.user['name']}.",
    }

    if role == "rider" and not order.get("rider_id"):
        order["rider_id"] = g.user["user_id"]
        order["rider_name"] = g.user["name"]

    order["status"] = new_status
    order["updated_at"] = utc_now_iso()
    order["timeline"].append(
        {
            "status": new_status,
            "actor": g.user["name"],
            "role": role,
            "message": note or default_messages.get(new_status, f"Status updated to {new_status}"),
            "timestamp": order["updated_at"],
        }
    )
    store.put_order(order)

    # Emit meaningful SNS notification per status transition
    if new_status == "READY_FOR_PICKUP":
        notifier.publish_event(
            event_type="ORDER_READY_FOR_PICKUP",
            subject=f"Byte&Bite Dispatch | Pickup ready at {order['restaurant_name']}",
            message=f"Order #{order_id} is ready for pickup at {order['restaurant_name']}. Est. payout ₹{RIDER_DELIVERY_PAYOUT_BASE + RIDER_DELIVERY_PAYOUT_BONUS}.",
            recipient_role="rider",
            recipient_email="all-available-riders@bytebite.demo",
            order_id=order_id,
        )
    notifier.publish_event(
        event_type=f"ORDER_{new_status}",
        subject=f"Byte&Bite | Order #{order_id} is {new_status.replace('_', ' ').title()}",
        message=note or default_messages.get(new_status, f"Status updated to {new_status}"),
        recipient_role="customer",
        recipient_email=order["customer_email"],
        order_id=order_id,
    )

    return jsonify({"order": order, "message": f"Order updated to {new_status.replace('_', ' ').title()}."})


@app.route("/api/orders/<order_id>/claim", methods=["POST"])
@roles_required("rider", "admin")
def api_claim_order(order_id: str):
    order = store.get_order(order_id)
    if not order:
        return json_error("Order not found.", 404)
    if order["status"] != "READY_FOR_PICKUP":
        return json_error("Only orders marked Ready for Pickup can be claimed.")
    if order.get("rider_id"):
        return json_error("This order has already been claimed by another rider.", 409)

    order["rider_id"] = g.user["user_id"]
    order["rider_name"] = g.user["name"]
    order["status"] = "OUT_FOR_DELIVERY"
    order["updated_at"] = utc_now_iso()
    order["timeline"].append(
        {
            "status": "OUT_FOR_DELIVERY",
            "actor": g.user["name"],
            "role": g.user["role"],
            "message": f"Claimed & picked up by {g.user['name']} ({g.user.get('vehicle_type') or 'Partner Vehicle'}). En route to customer.",
            "timestamp": order["updated_at"],
        }
    )
    store.put_order(order)

    notifier.publish_event(
        event_type="RIDER_ASSIGNED",
        subject=f"Byte&Bite | {g.user['name']} is on the way with #{order_id}",
        message=f"Your order from {order['restaurant_name']} has been picked up and is out for delivery.",
        recipient_role="customer",
        recipient_email=order["customer_email"],
        order_id=order_id,
    )
    return jsonify({"order": order, "message": f"Claimed order #{order_id}!"})


@app.route("/api/orders/<order_id>/cancel", methods=["POST"])
@login_required
def api_cancel_order(order_id: str):
    order = store.get_order(order_id)
    if not order:
        return json_error("Order not found.", 404)
    if g.user["role"] == "customer" and order["customer_id"] != g.user["user_id"]:
        return json_error("You can only cancel your own orders.", 403)
    if order["status"] not in {"PLACED", "ACCEPTED"} and g.user["role"] != "admin":
        return json_error("Orders already in preparation or delivery cannot be cancelled.")

    payload = request.get_json(silent=True) or {}
    reason = (payload.get("reason") or "Cancelled by customer").strip()
    order["status"] = "CANCELLED"
    order["updated_at"] = utc_now_iso()
    order["timeline"].append(
        {
            "status": "CANCELLED",
            "actor": g.user["name"],
            "role": g.user["role"],
            "message": reason,
            "timestamp": order["updated_at"],
        }
    )
    store.put_order(order)

    notifier.publish_event(
        event_type="ORDER_CANCELLED",
        subject=f"Byte&Bite | Order #{order_id} cancelled",
        message=f"Order #{order_id} at {order['restaurant_name']} was cancelled: {reason}",
        recipient_role="kitchen",
        recipient_email=f"kitchen@{order['restaurant_id']}.demo",
        order_id=order_id,
    )
    return jsonify({"order": order, "message": "Order cancelled."})


@app.route("/api/orders/<order_id>/review", methods=["POST"])
@login_required
def api_review_order(order_id: str):
    order = store.get_order(order_id)
    if not order:
        return json_error("Order not found.", 404)
    if order["customer_id"] != g.user["user_id"] and g.user["role"] != "admin":
        return json_error("Only the ordering customer can review this order.", 403)
    if order["status"] != "DELIVERED":
        return json_error("You can rate an order once it has been delivered.")

    payload = request.get_json(silent=True) or {}
    try:
        rating = int(payload.get("rating", 5))
    except (ValueError, TypeError):
        return json_error("Rating must be a number between 1 and 5.")
    rating = max(1, min(rating, 5))
    review_text = (payload.get("review") or "").strip()[:400]

    order["rating"] = rating
    order["review"] = review_text
    order["updated_at"] = utc_now_iso()
    store.put_order(order)

    # Update restaurant average rating cleanly
    rest = store.get_restaurant(order["restaurant_id"])
    if rest:
        prev_count = int(rest.get("review_count", 0))
        prev_avg = float(rest.get("rating", 4.5))
        new_count = prev_count + 1
        rest["rating"] = round((prev_avg * prev_count + rating) / new_count, 1)
        rest["review_count"] = new_count
        store.put_restaurant(rest)

    return jsonify({"order": order, "message": "Thanks for your review!"})


@app.route("/api/orders/<order_id>/reorder", methods=["POST"])
@login_required
def api_reorder(order_id: str):
    order = store.get_order(order_id)
    if not order:
        return json_error("Order not found.", 404)
    if g.user["role"] == "customer" and order["customer_id"] != g.user["user_id"]:
        return json_error("You can only reorder your own orders.", 403)
    rest = store.get_restaurant(order["restaurant_id"])
    if not rest or not rest.get("is_open", True):
        return json_error("This restaurant is currently closed.")

    cart = {
        "cart_key": get_cart_key(),
        "restaurant_id": order["restaurant_id"],
        "items": copy.deepcopy(order["items"]),
        "promo_code": "",
        "tip": 0,
    }
    store.put_cart(cart)
    return jsonify({"message": f"Loaded {len(order['items'])} items into your cart.", "redirect": "/checkout"})


# ---------------------------------------------------------------------------
# REST API: Rider Portal
# ---------------------------------------------------------------------------


@app.route("/api/rider/dashboard")
@roles_required("rider", "admin")
def api_rider_dashboard():
    orders = store.list_orders()
    available = [
        o for o in orders if o["status"] == "READY_FOR_PICKUP" and not o.get("rider_id")
    ]
    if g.user["role"] == "admin":
        active = [o for o in orders if o["status"] == "OUT_FOR_DELIVERY"]
        completed = [o for o in orders if o["status"] == "DELIVERED"]
    else:
        active = [
            o
            for o in orders
            if o.get("rider_id") == g.user["user_id"] and o["status"] == "OUT_FOR_DELIVERY"
        ]
        completed = [
            o
            for o in orders
            if o.get("rider_id") == g.user["user_id"] and o["status"] == "DELIVERED"
        ]

    earnings = sum(
        RIDER_DELIVERY_PAYOUT_BASE + RIDER_DELIVERY_PAYOUT_BONUS + float(o.get("tip", 0))
        for o in completed
    )
    return jsonify(
        {
            "is_available": bool(g.user.get("is_available", True)),
            "vehicle_type": g.user.get("vehicle_type") or "Electric Scooter (EV)",
            "available_orders": available,
            "active_orders": active,
            "completed_orders": completed[:20],
            "metrics": {
                "available_count": len(available),
                "active_count": len(active),
                "completed_count": len(completed),
                "earnings": round(earnings, 2),
            },
        }
    )


@app.route("/api/rider/availability", methods=["PATCH"])
@roles_required("rider", "admin")
def api_rider_availability():
    payload = request.get_json(silent=True) or {}
    g.user["is_available"] = bool(payload.get("is_available", True))
    store.put_user(g.user)
    return jsonify(
        {
            "is_available": g.user["is_available"],
            "message": f"You are now {'ONLINE' if g.user['is_available'] else 'OFFLINE'} for pickups.",
        }
    )


# ---------------------------------------------------------------------------
# REST API: Notifications (SNS), Admin Console & Diagnostics
# ---------------------------------------------------------------------------


@app.route("/api/notifications")
def api_notifications():
    limit = min(int(request.args.get("limit", 25)), 100)
    notifs = store.list_notifications(limit=limit)
    if g.user:
        if g.user["role"] == "customer":
            notifs = [
                n
                for n in notifs
                if n.get("recipient_email") == g.user["email"]
                or n.get("recipient_role") == "customer"
            ]
        elif g.user["role"] == "kitchen":
            notifs = [
                n
                for n in notifs
                if n.get("recipient_role") in {"kitchen", "admin"}
                or n.get("event_type") in {"ORDER_PLACED", "ORDER_CANCELLED", "MENU_ITEM_UPDATED"}
            ]
        elif g.user["role"] == "rider":
            notifs = [
                n
                for n in notifs
                if n.get("recipient_role") == "rider"
                or n.get("event_type") in {"ORDER_READY_FOR_PICKUP", "RIDER_ASSIGNED", "ORDER_DELIVERED"}
            ]
    else:
        notifs = notifs[:5]
    return jsonify(
        {
            "notifications": notifs,
            "mode": RUNTIME_MODE,
            "topic_arn": SNS_TOPIC_ARN or f"arn:aws:sns:{AWS_REGION}:local-demo:ByteBiteOrderEvents",
        }
    )


@app.route("/api/notifications/test", methods=["POST"])
@roles_required("admin")
def api_test_notification():
    payload = request.get_json(silent=True) or {}
    subject = (payload.get("subject") or "Byte&Bite | AWS SNS Health Test").strip()
    message = (
        payload.get("message")
        or f"Manual diagnostic notification triggered by {g.user['name']} in {RUNTIME_MODE.upper()} mode."
    ).strip()
    notif = notifier.publish_event(
        event_type="SYSTEM_HEALTH_TEST",
        subject=subject,
        message=message,
        recipient_role="admin",
        recipient_email=g.user["email"],
    )
    return jsonify({"notification": notif, "message": "Test notification dispatched."})


@app.route("/api/health")
def api_health():
    return jsonify(
        {
            "status": "ok",
            "app": "Byte&Bite",
            "mode": RUNTIME_MODE,
            "reason": RUNTIME_REASON,
            "aws_region": AWS_REGION,
            "tables": TABLE_CONFIG,
            "sns_topic_configured": bool(SNS_TOPIC_ARN),
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/admin/overview")
@roles_required("admin")
def api_admin_overview():
    orders = store.list_orders()
    restaurants = store.list_restaurants()
    users = [safe_user(u) for u in store.list_users()]
    notifs = store.list_notifications(limit=40)

    revenue = sum(float(o.get("total", 0)) for o in orders if o["status"] != "CANCELLED")
    active_orders = [
        o for o in orders if o["status"] not in {"DELIVERED", "CANCELLED"}
    ]
    riders = [u for u in users if u["role"] == "rider"]

    status_counts = {s: 0 for s in ORDER_STATUSES}
    for o in orders:
        if o["status"] in status_counts:
            status_counts[o["status"]] += 1

    return jsonify(
        {
            "mode": RUNTIME_MODE,
            "reason": RUNTIME_REASON,
            "aws_region": AWS_REGION,
            "sns_topic_arn": SNS_TOPIC_ARN or "Not set (Local Simulation Active)",
            "metrics": {
                "total_orders": len(orders),
                "active_orders": len(active_orders),
                "delivered_orders": status_counts["DELIVERED"],
                "gross_revenue": round(revenue, 2),
                "restaurants": len(restaurants),
                "users": len(users),
                "riders_online": sum(1 for r in riders if r.get("is_available", True)),
                "notifications": len(notifs),
            },
            "status_counts": status_counts,
            "orders": orders[:30],
            "restaurants": restaurants,
            "users": users,
            "notifications": notifs,
            "schema": DYNAMODB_SCHEMA_DOCS,
        }
    )


@app.route("/api/admin/iam-policy")
@roles_required("admin")
def api_admin_iam_policy():
    if IAM_POLICY_PATH.exists():
        return jsonify(json.loads(IAM_POLICY_PATH.read_text(encoding="utf-8")))
    return json_error("iam-policy.json not found.", 404)


@app.route("/api/admin/schema")
@roles_required("admin")
def api_admin_schema():
    return jsonify({"tables": DYNAMODB_SCHEMA_DOCS})


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    host = os.environ.get("HOST", "127.0.0.1")
    debug = os.environ.get("FLASK_ENV", "development").lower() == "development"
    logger.info("Serving Byte&Bite on http://%s:%s (mode=%s)", host, port, RUNTIME_MODE)
    app.run(host=host, port=port, debug=debug, use_reloader=False)
