#!/usr/bin/env python3
"""
Générateur d'événements de commandes (flux "orders").

Modes :
  --mode file  --n 50000          -> écrit orders_history.jsonl (n événements)
  --mode kafka --rate 20          -> publie ~20 événements/s dans le topic Kafka "orders"

Cas réels simulés :
  - ~5 % d'événements en retard (event_time reculé de 1 à 15 minutes)
  - ~2 % de doublons (même order_id et même status)
"""
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).parent
LATE_RATE = 0.05
DUP_RATE = 0.02
CANCEL_RATE = 0.08


def fmt(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def load_restaurants():
    with open(HERE / "restaurants.json", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class Generator:
    def __init__(self, seed=None):
        self.rnd = random.Random(seed)
        self.restaurants = load_restaurants()
        self.counter = 0

    def new_order(self):
        self.counter += 1
        r = self.rnd.choice(self.restaurants)
        items = self.rnd.randint(1, 6)
        return {
            "order_id": f"ORD-{self.counter:07d}",
            "restaurant_id": r["restaurant_id"],
            "customer_id": f"C-{self.rnd.randint(1, 20000):05d}",
            "city": r["city"],
            "amount_mad": round(items * self.rnd.uniform(25, 60) + self.rnd.uniform(5, 15), 2),
            "items_count": items,
            "distance_km": round(self.rnd.uniform(0.5, 9.0), 1),
            "courier_id": f"L-{r['city'][:3].upper()}-{self.rnd.randint(1, 20):02d}",
        }

    def event(self, order, status, ts):
        """Construit un événement ; 5 % sont en retard (event_time reculé)."""
        if self.rnd.random() < LATE_RATE:
            ts = ts - timedelta(seconds=self.rnd.randint(60, 15 * 60))
        ev = dict(order)
        ev["status"] = status
        ev["event_time"] = fmt(ts)
        return ev

    def with_duplicates(self, ev):
        return [ev, dict(ev)] if self.rnd.random() < DUP_RATE else [ev]


def run_file(n, out, seed):
    gen = Generator(seed)
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=7)
    span = (now - start).total_seconds()
    items = []  # (instant "réel" d'émission, événement)
    while len(items) < n:
        order = gen.new_order()
        t = start + timedelta(seconds=gen.rnd.uniform(0, span - 3600))
        steps = [("CREATED", t)]
        if gen.rnd.random() < CANCEL_RATE:
            steps.append(("CANCELLED", t + timedelta(minutes=gen.rnd.randint(2, 15))))
        else:
            t2 = t + timedelta(minutes=gen.rnd.randint(3, 12))
            steps.append(("PICKED_UP", t2))
            steps.append(("DELIVERED", t2 + timedelta(minutes=gen.rnd.randint(10, 35))))
        for status, ts in steps:
            for ev in gen.with_duplicates(gen.event(order, status, ts)):
                items.append((ts, ev))
    items.sort(key=lambda x: x[0])  # ordre d'arrivée = ordre réel ; les retards sont dans event_time
    with open(out, "w", encoding="utf-8") as f:
        for _, ev in items[:n]:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
    print(f"{n} événements écrits dans {out}")


def run_kafka(rate, bootstrap, topic, seed):
    from kafka import KafkaProducer  # pip install kafka-python

    gen = Generator(seed)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    pending = []  # commandes en cours : [order, prochain statut]
    sent = 0
    print(f"Publication vers {bootstrap} / topic '{topic}' à ~{rate} evt/s (Ctrl+C pour arrêter)")
    try:
        while True:
            if not pending or gen.rnd.random() < 0.4:
                order = gen.new_order()
                status = "CREATED"
                nxt = "CANCELLED" if gen.rnd.random() < CANCEL_RATE else "PICKED_UP"
                pending.append([order, nxt])
            else:
                i = gen.rnd.randrange(len(pending))
                order, status = pending[i]
                if status == "PICKED_UP":
                    pending[i][1] = "DELIVERED"
                else:
                    pending.pop(i)
            ts = datetime.now(timezone.utc)
            for ev in gen.with_duplicates(gen.event(order, status, ts)):
                producer.send(topic, key=ev["order_id"], value=ev)
                sent += 1
            if sent % (rate * 10) < 2:
                print(f"{sent} événements envoyés")
            time.sleep(1.0 / rate)
    except KeyboardInterrupt:
        producer.flush()
        print(f"\nArrêt. Total envoyé : {sent}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000, help="nombre d'événements (mode file)")
    ap.add_argument("--out", default=str(HERE / "orders_history.jsonl"))
    ap.add_argument("--rate", type=int, default=20, help="événements par seconde (mode kafka)")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="orders")
    ap.add_argument("--seed", type=int, default=None)
    a = ap.parse_args()
    if a.mode == "file":
        run_file(a.n, a.out, a.seed)
    else:
        run_kafka(a.rate, a.bootstrap, a.topic, a.seed)