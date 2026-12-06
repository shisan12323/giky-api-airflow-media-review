"""Airflow provider metadata without runtime imports."""

def get_provider_info():
    """Expose this standalone provider to Airflow's native plugin registry."""
    return {
        "package-name": "airflow-provider-giky-media-review",
        "name": "Giky API Media Review",
        "description": "Read-only hook and media review sensor for Giky API.",
        "connection-types": [
            {"connection-type": "giky_media_api", "hook-class-name": "giky_airflow_media_review.provider.GikyApiHook"}
        ],
    }
