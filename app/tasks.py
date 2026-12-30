
from app.collector import collect_pages
from app.storage import (
    init_db,
    create_research,
    update_research_status,
    add_event
)


def run_collection(
    query: str,
    limit: int = 3,
    research_id: str | None = None
) -> dict:
    init_db()

    if research_id is None:
        research_id = create_research(query)

    update_research_status(
        research_id,
        "running"
    )

    add_event(
        research_id,
        "collection_started",
        {"query": query, "limit": limit}
    )

    try:
        result = collect_pages(query, limit, research_id=research_id)

        add_event(
            research_id,
            "search_completed",
            {
                "found": result["found"],
                "providers_used": result.get(
                    "providers_used", []
                ),
                "provider_errors": result.get(
                    "provider_errors", []
                )
            }
        )

        for page in result["pages"]:
            event_type = (
                "page_read"
                if page["status"] == "ok"
                else "page_error"
            )

            add_event(
                research_id,
                event_type,
                page
            )

        add_event(
            research_id,
            "collection_finished",
            {
                "found": result["found"],
                "read_ok": result["read_ok"],
                "read_errors": len(result["pages"]) - result["read_ok"],
            }
        )

        update_research_status(
            research_id,
            "completed"
        )

        return {
            "research_id": research_id,
            "found": result["found"],
            "read_ok": result["read_ok"]
        }

    except Exception as error:
        add_event(
            research_id,
            "collection_failed",
            {"error": str(error)[:500]}
        )

        update_research_status(
            research_id,
            "failed"
        )

        raise
