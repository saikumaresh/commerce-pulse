"""Reference data: products, customers and starting stock.

Everything is derived from a seeded RNG, so the same seed always yields the same catalog.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

REGIONS: tuple[str, ...] = ("North", "South", "East", "West", "Central")
CATEGORIES: tuple[str, ...] = ("apparel", "footwear", "beauty", "home", "accessories")
CITIES: dict[str, tuple[str, ...]] = {
    "North": ("Delhi", "Chandigarh", "Lucknow"),
    "South": ("Chennai", "Bengaluru", "Hyderabad"),
    "East": ("Kolkata", "Bhubaneswar", "Guwahati"),
    "West": ("Mumbai", "Pune", "Ahmedabad"),
    "Central": ("Bhopal", "Indore", "Nagpur"),
}


@dataclass(frozen=True)
class Product:
    product_id: str
    category: str
    unit_price: float


@dataclass
class Customer:
    customer_id: str
    region: str
    city: str
    address_version: int = 1


@dataclass
class Catalog:
    products: list[Product]
    customers: list[Customer]
    stock: dict[str, int] = field(default_factory=dict)

    @classmethod
    def build(
        cls,
        rng: random.Random,
        n_products: int = 200,
        n_customers: int = 5_000,
        starting_stock: int = 500,
    ) -> Catalog:
        products = [
            Product(
                product_id=f"P{i:05d}",
                category=rng.choice(CATEGORIES),
                unit_price=round(rng.uniform(199.0, 4_999.0), 2),
            )
            for i in range(n_products)
        ]
        customers = []
        for i in range(n_customers):
            region = rng.choice(REGIONS)
            customers.append(
                Customer(customer_id=f"C{i:06d}", region=region, city=rng.choice(CITIES[region]))
            )
        stock = {p.product_id: starting_stock for p in products}
        return cls(products=products, customers=customers, stock=stock)
