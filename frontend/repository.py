"""Bounded reads and collection-wide aggregates for the integrated workspace."""

from collections import Counter
from datetime import datetime, timedelta, timezone
from functools import lru_cache
import atexit
import os
import re

from pymongo import MongoClient

from frontend.job_data import (
    CATALOG, canonical_skill, clean_text, compute_match_score, country_pattern,
    filter_jobs, normalize_job, parse_datetime, score_breakdown, skill_pattern,
)

MODES = {"All sources": None, "Live": "live", "Replay": "replay", "Import": "import", "Unknown": "unknown"}


TITLE_NOISE = re.compile(r"\(.*?\)|\[.*?\]|\b[hfmwxd](?:/[hfmwxd])+\b|\b(?:senior|sr|junior|jr|medior|confirmé|expérimenté|cdi|cdd)\b\.?/?", re.IGNORECASE)


def role_name(title: str) -> str:
    """'Senior AI Engineer (H/F) - CDI Paris' and 'AI Engineer' count as the same role."""
    text = re.split(r"\s[-–—]\s|[|,]", TITLE_NOISE.sub(" ", title).strip(" -–—|,"))[0]
    return " ".join(text.split()).lower()


def mode_query(mode=None) -> dict:
    if not mode:
        return {}
    if mode == "unknown":
        return {"$or": [{"_ingestion_mode": "unknown"}, {"_ingestion_mode": None}, {"_ingestion_mode": ""}]}
    return {"_ingestion_mode": mode}


def combine(*queries) -> dict:
    clauses = [query for query in queries if query]
    return {"$and": clauses} if len(clauses) > 1 else clauses[0] if clauses else {}


def text_value(field: str):
    return {"$convert": {"input": "$" + field, "to": "string", "onError": "", "onNull": ""}}


def has_value(field: str):
    return {"$ne": [{"$trim": {"input": text_value(field)}}, ""]}


def mode_expression():
    return {"$cond": [has_value("_ingestion_mode"), "$_ingestion_mode", "unknown"]}


class JobRepository:
    def __init__(self, database):
        self.db = database
        self.jobs = database["jobs"]

    def ping(self):
        self.db.command("ping")

    def job_query(self, *, mode=None, search="", location="", company="", days=0, description="Any"):
        clauses = [mode_query(mode)]
        if search.strip():
            regex = {"$regex": re.escape(search.strip()), "$options": "i"}
            clauses.append({"$or": [{field: regex} for field in ("title", "company", "location", "skills", "description")]})
        for field, value in (("location", location), ("company", company)):
            if value.strip():
                clauses.append({field: {"$regex": re.escape(value.strip()), "$options": "i"}})
        if days:
            cutoff = datetime.now(timezone.utc) - timedelta(days=days)
            clauses.append({"$expr": {"$gte": [{"$convert": {"input": "$date_posted", "to": "date", "onError": None, "onNull": None}}, cutoff]}})
        if description != "Any":
            expr = has_value("description")
            clauses.append({"$expr": expr if description == "Available" else {"$not": [expr]}})
        return combine(*clauses)

    def jobs_page(self, query=None, page=1, page_size=25, sort="Recently observed"):
        query = query or {}
        size = max(1, min(100, int(page_size)))
        total = self.jobs.count_documents(query)
        page = min(max(1, int(page)), max(1, (total + size - 1) // size))
        field = "date_posted" if sort == "Recently posted" else "timestamp"
        docs = list(self.jobs.find(query).sort([(field, -1), ("_id", 1)]).skip((page - 1) * size).limit(size))
        return [normalize_job(doc) for doc in docs], total, page

    def recommendations(self, profile, filters, *, mode=None, location_filter="Any location", limit=5000):
        """Filter in Mongo before the candidate cap; never rank only a global newest-500 slice."""
        alternatives = []
        target = clean_text(profile.get("target_role"))
        tokens = re.findall(r"[\w+#]+", target)
        if tokens:
            pattern = "".join("(?=.*" + re.escape(token) + ")" for token in tokens) + ".*"
            alternatives.append({"title": {"$regex": pattern, "$options": "i"}})
        for skill in profile.get("skills", []):
            canonical = canonical_skill(skill)
            aliases = [canonical, *CATALOG.get(canonical, [])]
            pattern = "|".join(skill_pattern(alias) for alias in aliases)
            alternatives.extend({field: {"$regex": pattern, "$options": "i"}} for field in ("skills", "description", "title"))
        scope = self.job_query(mode=mode, search=filters.get("query", ""))
        if alternatives:
            scope = combine(scope, {"$or": alternatives})
        if location_filter != "Any location":
            scope = combine(scope, {"location": {"$regex": country_pattern(location_filter), "$options": "i"}})
        cap = max(1, min(int(limit), 10000))
        eligible = self.jobs.count_documents(scope)
        docs = self.jobs.find(scope).sort([("timestamp", -1), ("_id", 1)]).limit(cap)
        jobs = filter_jobs([normalize_job(doc) for doc in docs], filters, location_filter)
        results = []
        for job in jobs:
            points = score_breakdown(profile, job)
            # Neutral preferences alone must never create an unrelated recommendation.
            if points["Role"] or points["Skills"]:
                results.append((job, compute_match_score(profile, job)))
        key = (lambda item: (item[0].get("date_posted", ""), item[1], item[0]["id"])) if filters.get("sort_by") == "Most recent" else (lambda item: (item[1], item[0].get("date_posted", ""), item[0]["id"]))
        results.sort(key=key, reverse=True)
        return results, {"eligible": eligible, "loaded": min(eligible, cap), "cap": cap}

    def country_count(self, country, mode=None):
        """Jobs stored for a country regardless of role or skills, to tell "no data" from "no match"."""
        return self.jobs.count_documents(combine(mode_query(mode), {"location": {"$regex": country_pattern(country), "$options": "i"}}))

    def live_market(self, mode=None):
        """All charts here use the complete matched collection, not an explorer page."""
        def top(field, limit=15):
            return [{"$match": {"$expr": has_value(field)}},
                    {"$group": {"_id": {"$toLower": {"$trim": {"input": text_value(field)}}}, "job_count": {"$sum": 1}}},
                    {"$sort": {"job_count": -1, "_id": 1}}, {"$limit": limit}]
        date_expr = {"$convert": {"input": "$date_posted", "to": "date", "onError": None, "onNull": None}}
        facets = {
            "totals": [{"$group": {"_id": None, "total_jobs": {"$sum": 1},
                         "with_description": {"$sum": {"$cond": [has_value("description"), 1, 0]}},
                         "with_skills_field": {"$sum": {"$cond": [{"$or": [has_value("skills"), {"$and": [{"$isArray": "$skills"}, {"$ne": ["$skills", []]}]}]}, 1, 0]}},
                         "with_posted_date": {"$sum": {"$cond": [{"$ne": [date_expr, None]}, 1, 0]}},
                         "with_salary": {"$sum": {"$cond": [{"$or": [{"$isNumber": "$min_amount"}, {"$isNumber": "$max_amount"}]}, 1, 0]}}}}],
            "companies": top("company"), "locations": top("location"), "titles": top("title"),
            "company_count": [{"$match": {"$expr": has_value("company")}}, {"$group": {"_id": {"$toLower": {"$trim": {"input": text_value("company")}}}}}, {"$count": "count"}],
            "sources": [{"$group": {"_id": mode_expression(), "job_count": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
            "daily": [{"$set": {"posted": date_expr}}, {"$match": {"posted": {"$ne": None}}},
                      {"$group": {"_id": {"$dateToString": {"format": "%Y-%m-%d", "date": "$posted", "timezone": "UTC"}}, "job_count": {"$sum": 1}}},
                      {"$sort": {"_id": -1}}, {"$limit": 90}, {"$sort": {"_id": 1}}],
        }
        result = list(self.jobs.aggregate([{"$match": mode_query(mode)}, {"$facet": facets}], maxTimeMS=20000))[0]
        result["totals"] = result["totals"][0] if result["totals"] else {"total_jobs": 0}
        result["totals"]["total_companies"] = result["company_count"][0]["count"] if result["company_count"] else 0
        return result

    def quality(self, mode=None):
        fields = ["title", "company", "location", "description", "skills", "date_posted", "job_url", "job_level", "job_type", "currency", "interval"]
        counts = {field: {"$sum": {"$cond": [{"$or": [has_value(field), {"$and": [{"$isArray": "$" + field}, {"$ne": ["$" + field, []]}]}]}, 1, 0]}} for field in fields}
        rows = list(self.jobs.aggregate([{"$match": mode_query(mode)}, {"$group": {"_id": None, "total": {"$sum": 1}, **counts}}], maxTimeMS=20000))
        row = rows[0] if rows else {"total": 0}
        total = row["total"]
        return [{"Field": field, "Available": row.get(field, 0), "Missing": total - row.get(field, 0), "Coverage (%)": round(100 * row.get(field, 0) / total, 1) if total else 0} for field in fields]

    def snapshot(self, mode=None):
        return self.db["analytics_snapshots"].find_one({"_id": "market:" + (mode or "all")})

    def top_titles(self, mode=None, location="", after=None, limit=10):
        """Most repeated roles, using the trend page's location and history filters."""
        query = combine(mode_query(mode), {"location": {"$regex": re.escape(location), "$options": "i"}} if location else {},
                        {"timestamp": {"$gte": after}} if after else {})
        rows = self.jobs.find(query, {"title": 1, "_id": 0})
        counts = Counter(filter(None, (role_name(clean_text(row.get("title"))) for row in rows)))
        ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:limit]
        return [{"_id": name, "job_count": count} for name, count in ranked]

    def trend_dimensions(self, mode=None):
        query = mode_query(mode)
        # Bounded selector; free-text location filtering remains available for other locations.
        locations = list(self.db["market_trends"].aggregate([
            {"$match": query}, {"$group": {"_id": "$location"}}, {"$sort": {"_id": 1}}, {"$limit": 200}
        ]))
        return [row["_id"] for row in locations if row.get("_id")]

    def trend_page(self, mode=None, location="", after=None, page=1, page_size=100):
        query = combine(mode_query(mode), {"location": {"$regex": re.escape(location), "$options": "i"}} if location else {},
                        {"window_start": {"$gte": after}} if after else {})
        size = max(1, min(int(page_size), 500))
        collection = self.db["market_trends"]
        total = collection.count_documents(query)
        page = min(max(1, int(page)), max(1, (total + size - 1) // size))
        docs = list(collection.find(query).sort([("window_start", -1), ("_id", 1)]).skip((page - 1) * size).limit(size))
        return docs, total, page

    def pipeline_status(self):
        collections = self.db.list_collection_names()
        count = lambda name, query=None: self.db[name].count_documents(query or {}) if name in collections else 0
        latest = self.jobs.find_one({}, {"timestamp": 1, "processed_at": 1}, sort=[("processed_at", -1)])
        return {
            "jobs": count("jobs"), "events_published": count("stream_events", {"published": True}),
            "events_pending": count("stream_events", {"published": False}),
            "trend_documents": count("market_trends"), "rejected_records": count("rejected_events"),
            "latest_job": latest, "streams": list(self.db["pipeline_status"].find({})),
            "snapshots": list(self.db["analytics_snapshots"].find({}, {"_id": 1, "generated_at": 1, "source_jobs": 1})),
        }


@lru_cache(maxsize=4)
def _repository(uri, database):
    client = MongoClient(uri, serverSelectionTimeoutMS=3000, connectTimeoutMS=3000, socketTimeoutMS=25000, tz_aware=True)
    atexit.register(client.close)
    return JobRepository(client[database])


def _require_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def get_repository():
    return _repository(_require_env("MONGODB_URI"), _require_env("MONGODB_DATABASE"))
