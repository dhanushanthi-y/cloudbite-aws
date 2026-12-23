/* =========================================================================
   Byte&Bite — Frontend Application Logic & REST API Client
   ========================================================================= */

window.ByteBite = (() => {
  let cartState = { items: [], item_count: 0, total: 0 };

  const STATUS_META = {
    PLACED: { label: "Placed", cls: "badge-saffron" },
    ACCEPTED: { label: "Accepted", cls: "badge-brand" },
    PREPARING: { label: "Preparing", cls: "badge-saffron" },
    READY_FOR_PICKUP: { label: "Ready for Pickup", cls: "badge-dark" },
    OUT_FOR_DELIVERY: { label: "Out for Delivery", cls: "badge-brand" },
    DELIVERED: { label: "Delivered", cls: "badge-herb" },
    CANCELLED: { label: "Cancelled", cls: "badge-crimson" },
  };

  function money(amount) {
    const val = Number(amount || 0);
    return `₹${val.toLocaleString("en-IN", {
      minimumFractionDigits: val % 1 === 0 ? 0 : 2,
      maximumFractionDigits: 2,
    })}`;
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function formatTime(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  }

  function formatDateTime(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString([], {
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    });
  }

  function statusBadge(status) {
    const meta = STATUS_META[status] || { label: status, cls: "badge-neutral" };
    return `<span class="badge ${meta.cls}">${escapeHtml(meta.label)}</span>`;
  }

  function toast(message, type = "info") {
    let container = document.getElementById("toast-container");
    if (!container) {
      container = document.createElement("div");
      container.id = "toast-container";
      container.className = "toast-container";
      document.body.appendChild(container);
    }
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transform = "translateY(8px)";
      el.style.transition = "all 0.2s ease";
      setTimeout(() => el.remove(), 220);
    }, 3400);
  }

  async function api(url, options = {}) {
    const config = {
      method: options.method || "GET",
      headers: {
        "Content-Type": "application/json",
        ...(options.headers || {}),
      },
      credentials: "same-origin",
    };
    if (options.body !== undefined) {
      config.body =
        typeof options.body === "string"
          ? options.body
          : JSON.stringify(options.body);
    }
    const res = await fetch(url, config);
    let data = {};
    try {
      data = await res.json();
    } catch {
      data = {};
    }
    if (!res.ok) {
      const err = new Error(data.error || `Request failed (${res.status})`);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  // -----------------------------------------------------------------------
  // Cart State & Drawer
  // -----------------------------------------------------------------------

  async function refreshCart() {
    try {
      const data = await api("/api/cart");
      cartState = data.cart;
      updateCartUI();
      return cartState;
    } catch (err) {
      console.warn("Cart load skipped:", err.message);
      return cartState;
    }
  }

  function updateCartUI() {
    const countEl = document.getElementById("nav-cart-count");
    if (countEl) countEl.textContent = cartState.item_count || 0;

    const drawerBody = document.getElementById("cart-drawer-body");
    const drawerFoot = document.getElementById("cart-drawer-foot");
    if (drawerBody && drawerFoot) {
      if (!cartState.items || cartState.items.length === 0) {
        drawerBody.innerHTML = `
          <div class="empty-state">
            <div style="font-size:2.4rem;">🍽️</div>
            <h3>Your bag is empty</h3>
            <p>Explore artisan kitchens and add your favorites to get started.</p>
            <a href="/restaurants" class="btn btn-primary btn-sm" style="margin-top:12px;">Browse Restaurants</a>
          </div>`;
        drawerFoot.innerHTML = "";
      } else {
        drawerBody.innerHTML = `
          <div style="margin-bottom:14px;padding-bottom:12px;border-bottom:1px solid var(--border-hairline);">
            <span class="badge badge-brand">From ${escapeHtml(cartState.restaurant_name || "Kitchen")}</span>
            <div style="font-size:0.8rem;color:var(--ink-muted);margin-top:4px;">Est. delivery in ${cartState.delivery_time_mins || 28} mins</div>
          </div>
          ${cartState.items
            .map(
              (item) => `
            <div class="cart-item-row">
              <div style="flex:1;">
                <div style="display:flex;align-items:center;gap:6px;">
                  <span class="diet-mark ${item.is_veg ? "" : "non-veg"}"></span>
                  <strong style="font-size:0.9rem;">${escapeHtml(item.name)}</strong>
                </div>
                <div style="font-size:0.82rem;color:var(--ink-muted);margin-top:2px;">${money(item.price)} each</div>
                ${
                  item.notes
                    ? `<div style="font-size:0.78rem;color:var(--brand);margin-top:2px;">Note: ${escapeHtml(item.notes)}</div>`
                    : ""
                }
              </div>
              <div style="display:flex;flex-direction:column;align-items:flex-end;gap:6px;">
                <div class="qty-control">
                  <button type="button" onclick="ByteBite.updateCartQty('${escapeHtml(item.item_id)}', ${item.qty - 1})">−</button>
                  <span>${item.qty}</span>
                  <button type="button" onclick="ByteBite.updateCartQty('${escapeHtml(item.item_id)}', ${item.qty + 1})">+</button>
                </div>
                <strong style="font-size:0.86rem;">${money(item.price * item.qty)}</strong>
              </div>
            </div>`
            )
            .join("")}
          <div style="margin-top:16px;">
            <div class="cart-summary-row"><span>Subtotal</span><span>${money(cartState.subtotal)}</span></div>
            <div class="cart-summary-row"><span>Delivery fee</span><span>${money(cartState.delivery_fee)}</span></div>
            ${
              cartState.discount > 0
                ? `<div class="cart-summary-row" style="color:var(--herb);"><span>Discount (${escapeHtml(cartState.promo_code)})</span><span>−${money(cartState.discount)}</span></div>`
                : ""
            }
            <div class="cart-summary-row"><span>Taxes (GST 5%)</span><span>${money(cartState.tax)}</span></div>
            <div class="cart-summary-row total"><span>Total</span><span>${money(cartState.total)}</span></div>
          </div>`;
        drawerFoot.innerHTML = `
          <div style="display:flex;gap:10px;">
            <button type="button" class="btn btn-outline btn-sm" onclick="ByteBite.clearCart()">Clear</button>
            <a href="/checkout" class="btn btn-primary btn-block">Proceed to Checkout · ${money(cartState.total)}</a>
          </div>`;
      }
    }

    document.dispatchEvent(
      new CustomEvent("bytebite:cart-updated", { detail: cartState })
    );
  }

  async function addToCart(restaurantId, itemId, qty = 1, notes = "", replace = false) {
    try {
      const data = await api("/api/cart/items", {
        method: "POST",
        body: { restaurant_id: restaurantId, item_id: itemId, qty, notes, replace },
      });
      cartState = data.cart;
      updateCartUI();
      toast("Added to your bag!", "success");
      return cartState;
    } catch (err) {
      if (err.status === 409 && err.data && err.data.conflict) {
        const ok = window.confirm(
          `${err.message}\n\nClick OK to replace your current bag with ${err.data.new_restaurant}.`
        );
        if (ok) {
          return addToCart(restaurantId, itemId, qty, notes, true);
        }
        return null;
      }
      toast(err.message, "error");
      return null;
    }
  }

  async function updateCartQty(itemId, newQty) {
    try {
      const data = await api(`/api/cart/items/${encodeURIComponent(itemId)}`, {
        method: "PATCH",
        body: { qty: newQty },
      });
      cartState = data.cart;
      updateCartUI();
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function clearCart() {
    try {
      const data = await api("/api/cart", { method: "DELETE" });
      cartState = data.cart;
      updateCartUI();
      toast("Bag cleared.");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function openDrawer(drawerId) {
    const backdrop = document.getElementById("drawer-backdrop");
    const panel = document.getElementById(drawerId);
    if (backdrop) backdrop.classList.add("open");
    if (panel) panel.classList.add("open");
    if (drawerId === "notif-drawer") loadNotificationsDrawer();
    if (drawerId === "cart-drawer") refreshCart();
  }

  function closeAllDrawers() {
    document.querySelectorAll(".drawer-panel.open").forEach((el) => el.classList.remove("open"));
    const backdrop = document.getElementById("drawer-backdrop");
    if (backdrop) backdrop.classList.remove("open");
  }

  // -----------------------------------------------------------------------
  // SNS Notification Drawer
  // -----------------------------------------------------------------------

  async function loadNotificationsDrawer() {
    const body = document.getElementById("notif-drawer-body");
    if (!body) return;
    body.innerHTML = `<p style="color:var(--ink-muted);font-size:0.9rem;">Loading event feed…</p>`;
    try {
      const data = await api("/api/notifications?limit=20");
      const notifs = data.notifications || [];
      if (!notifs.length) {
        body.innerHTML = `<div class="empty-state"><h3>No events yet</h3><p>Order updates and dispatch alerts will appear here in real time.</p></div>`;
        return;
      }
      body.innerHTML = `
        <div style="margin-bottom:14px;padding:10px 12px;border-radius:10px;background:var(--bg-subtle);font-size:0.78rem;color:var(--ink-secondary);">
          <strong>Topic:</strong> <span class="font-mono" style="word-break:break-all;">${escapeHtml(data.topic_arn)}</span>
        </div>
        ${notifs
          .map(
            (n) => `
          <div class="notif-card">
            <div class="notif-card-top">
              <span class="badge ${n.channel === "SNS" ? "badge-herb" : "badge-saffron"}">
                ${n.channel === "SNS" ? "AWS SNS" : "SNS Simulated"}
              </span>
              <span class="badge badge-neutral">${escapeHtml(n.event_type)}</span>
            </div>
            <strong>${escapeHtml(n.subject)}</strong>
            <p>${escapeHtml(n.message)}</p>
            <small>ID: ${escapeHtml(n.sns_message_id)} · ${formatDateTime(n.created_at)}</small>
            ${
              n.order_id
                ? `<div style="margin-top:8px;"><a href="/track/${encodeURIComponent(n.order_id)}" class="badge badge-brand">Track #${escapeHtml(n.order_id)} →</a></div>`
                : ""
            }
          </div>`
          )
          .join("")}`;
    } catch (err) {
      body.innerHTML = `<div class="alert alert-warn">${escapeHtml(err.message)}</div>`;
    }
  }

  async function logout() {
    try {
      await api("/api/auth/logout", { method: "POST" });
      toast("Signed out.");
      setTimeout(() => (window.location.href = "/"), 250);
    } catch (err) {
      toast(err.message, "error");
    }
  }

  function initChrome() {
    // User dropdown
    const trigger = document.getElementById("user-menu-trigger");
    const menu = document.getElementById("user-dropdown");
    if (trigger && menu) {
      trigger.addEventListener("click", (e) => {
        e.stopPropagation();
        menu.classList.toggle("open");
      });
      document.addEventListener("click", () => menu.classList.remove("open"));
    }

    // Mobile nav toggle
    const mobileBtn = document.getElementById("mobile-nav-toggle");
    const navLinks = document.getElementById("nav-links");
    if (mobileBtn && navLinks) {
      mobileBtn.addEventListener("click", () => navLinks.classList.toggle("open"));
    }

    // Backdrop dismiss
    const backdrop = document.getElementById("drawer-backdrop");
    if (backdrop) backdrop.addEventListener("click", closeAllDrawers);

    // Hydrate cart badge
    refreshCart();
  }

  document.addEventListener("DOMContentLoaded", initChrome);

  return {
    api,
    money,
    escapeHtml,
    formatTime,
    formatDateTime,
    statusBadge,
    toast,
    refreshCart,
    getCart: () => cartState,
    addToCart,
    updateCartQty,
    clearCart,
    openDrawer,
    closeAllDrawers,
    loadNotificationsDrawer,
    logout,
  };
})();
