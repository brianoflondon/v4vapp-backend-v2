"""
Navigation Manager

Manages the admin interface navigation menu and breadcrumbs.
"""

from dataclasses import dataclass


@dataclass
class NavigationItem:
    """Represents a navigation menu item"""

    name: str
    url: str
    icon: str
    description: str
    active: bool = False
    badge: str | None = None
    badge_color: str = "primary"


class NavigationManager:
    """Manages admin interface navigation"""

    def __init__(self):
        self._navigation_items = [
            NavigationItem(
                name="Dashboard", url="/admin", icon="🏠", description="Admin dashboard overview"
            ),
            NavigationItem(
                name="Transaction Reports",
                url="/admin/transaction-reports",
                icon="🧾",
                description="Detailed explanations of each transaction",
                badge="Tx",
                badge_color="info",
            ),
            NavigationItem(
                name="Pending Rebalances",
                url="/admin/pending-rebalances",
                icon="⚖️",
                description="Pending buy and sell sums, the net trade, and recent exchange fills",
                badge="Trades",
                badge_color="warning",
            ),
            NavigationItem(
                name="Users",
                url="/admin/users",
                icon="👥",
                description="View VSC Liability user accounts and balances",
                badge="Users",
                badge_color="info",
            ),
            NavigationItem(
                name="Negative Balances",
                url="/admin/negative-balances",
                icon="⚠️",
                description="Customers with a significant negative Hive, HBD, or sats balance",
                badge="Debts",
                badge_color="danger",
            ),
            NavigationItem(
                name="Account Balances",
                url="/admin/accounts",
                icon="🏦",
                description="View ledger account balances and transaction history",
                badge="Ledger",
                badge_color="success",
            ),
            NavigationItem(
                name="V4V Configuration",
                url="/admin/v4vconfig",
                icon="⚙️",
                description="Manage V4VApp configuration settings",
                badge="Config",
                badge_color="info",
            ),
            NavigationItem(
                name="Quote Sources",
                url="/admin/quote-sources",
                icon="💱",
                description="Turn price quote services on or off",
                badge="Prices",
                badge_color="warning",
            ),
            NavigationItem(
                name="Financial Reports",
                url="/admin/financial-reports",
                icon="📊",
                description="Balance sheet, profit & loss, and comprehensive financial reports",
                badge="Reports",
                badge_color="info",
            ),
            NavigationItem(
                name="Ledger Entries",
                url="/admin/ledger-entries",
                icon="📚",
                description="Browse and search ledger entries",
                badge="Ledger",
                badge_color="secondary",
            ),
            NavigationItem(
                name="Limit Order Creates",
                url="/admin/ledger-entries/limit-order-create",
                icon="📒",
                description="Ledger entries filtered to op_type limit_order_create",
                badge="Ledger",
                badge_color="secondary",
            ),
            NavigationItem(
                name="Ledger Editor",
                url="/admin/ledger-editor",
                icon="✏️",
                description="Edit and create ledger entries with quick-action presets",
                badge="Editor",
                badge_color="warning",
            ),
            NavigationItem(
                name="Replay",
                url="/admin/replay-deposit",
                icon="🔁",
                description="Retry failed HBD/HIVE deposit follow-on Lightning pays without reversing the deposit",
                badge="Recover",
                badge_color="danger",
            ),
            # Add more items here as you expand the admin interface
            # NavigationItem(
            #     name="User Management",
            #     url="/admin/users",
            #     icon="👥",
            #     description="Manage users and permissions"
            # ),
            # NavigationItem(
            #     name="System Logs",
            #     url="/admin/logs",
            #     icon="📋",
            #     description="View system logs and monitoring"
            # ),
            # NavigationItem(
            #     name="Database",
            #     url="/admin/database",
            #     icon="🗄️",
            #     description="Database management and monitoring"
            # ),
        ]

    def get_navigation_items(self, current_path: str = "") -> list[NavigationItem]:
        """Get navigation items with active state."""

        def _is_match(path: str, url: str) -> bool:
            return path == url or path.startswith(url + "/")

        matching_urls = [
            item.url for item in self._navigation_items if _is_match(current_path, item.url)
        ]
        best_match_length = max((len(url) for url in matching_urls), default=0)

        items = []
        for item in self._navigation_items:
            # Create a copy to avoid modifying the original
            is_active = _is_match(current_path, item.url) and len(item.url) == best_match_length
            nav_item = NavigationItem(
                name=item.name,
                url=item.url,
                icon=item.icon,
                description=item.description,
                active=is_active,
                badge=item.badge,
                badge_color=item.badge_color,
            )
            items.append(nav_item)
        return items

    def add_navigation_item(self, item: NavigationItem) -> None:
        """Add a new navigation item"""
        self._navigation_items.append(item)

    def remove_navigation_item(self, name: str) -> bool:
        """Remove a navigation item by name"""
        for i, item in enumerate(self._navigation_items):
            if item.name == name:
                self._navigation_items.pop(i)
                return True
        return False

    def get_breadcrumbs(self, current_path: str) -> list[dict[str, str]]:
        """Generate breadcrumbs based on current path"""
        breadcrumbs = [{"name": "Admin", "url": "/admin"}]

        # Find matching navigation item
        for item in self._navigation_items:
            if current_path.startswith(item.url) and item.url != "/admin":
                breadcrumbs.append({"name": item.name, "url": item.url})
                break

        return breadcrumbs
