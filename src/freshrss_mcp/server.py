"""FreshRSS MCP Server implementation."""

import asyncio
import logging
import os
from typing import List, Optional, Dict, Any

from dotenv import load_dotenv
from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel, Field

from .client import FreshRSSClient, AuthenticationError

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize MCP server
mcp = FastMCP("FreshRSS MCP Server")

# Global client instance
client: Optional[FreshRSSClient] = None
authentication_lock = asyncio.Lock()


class GetArticlesParams(BaseModel):
    """Parameters for fetching articles."""
    folder: Optional[str] = Field(None, description="Folder/label name to filter by")
    feed_url: Optional[str] = Field(None, description="Feed URL to filter by")
    show_read: bool = Field(False, description="Include read articles")
    starred_only: bool = Field(False, description="Show only starred articles")
    count: int = Field(50, description="Number of articles to fetch (max ~1000)")
    order: str = Field("newest", description="Sort order: 'newest' or 'oldest'")
    continuation: Optional[str] = Field(None, description="Continuation token for pagination")


class MarkArticlesParams(BaseModel):
    """Parameters for marking articles."""
    article_ids: List[str] = Field(..., description="List of article IDs")


class AddLabelParams(BaseModel):
    """Parameters for adding labels."""
    article_ids: List[str] = Field(..., description="List of article IDs")
    label: str = Field(..., description="Label name to add")


class SubscribeParams(BaseModel):
    """Parameters for subscribing to a feed."""
    feed_url: str = Field(..., description="URL of the feed to subscribe to")
    title: Optional[str] = Field(None, description="Custom title for the feed")
    folder: Optional[str] = Field(None, description="Folder to add the feed to")


class UnsubscribeParams(BaseModel):
    """Parameters for unsubscribing from a feed."""
    feed_url: str = Field(..., description="URL of the feed to unsubscribe from")


async def ensure_authenticated():
    """Initialize the shared client using the server environment."""
    global client
    async with authentication_lock:
        if client is None:
            base_url = os.getenv("FRESHRSS_URL")
            email = os.getenv("FRESHRSS_EMAIL")
            api_password = os.getenv("FRESHRSS_API_PASSWORD")

            if not all([base_url, email, api_password]):
                raise AuthenticationError("FreshRSS server credentials are incomplete.")

            candidate = FreshRSSClient(base_url, email, api_password)
            try:
                await candidate.authenticate()
            except (Exception, asyncio.CancelledError):
                await candidate.close()
                raise
            client = candidate
        return client


@mcp.tool()
async def freshrss_authenticate() -> Dict[str, Any]:
    """Authenticate with the FreshRSS instance configured on the server."""
    try:
        session = await ensure_authenticated()
        return {
            "success": True,
            "message": "Successfully authenticated with FreshRSS",
            "user": session.email,
            "instance": session.base_url
        }
    except Exception:
        logger.error("FreshRSS authentication failed")
        return {
            "success": False,
            "error": "FreshRSS authentication failed. Check the server configuration."
        }


@mcp.tool()
async def freshrss_list_folders() -> Dict[str, Any]:
    """List all folders/categories/tags in FreshRSS."""
    try:
        client = await ensure_authenticated()
        tag_list = await client.get_tag_list()
        
        folders = []
        for tag in tag_list.folders:
            folders.append({
                "name": tag.label,
                "id": tag.id,
                "type": "folder"
            })
        
        return {
            "success": True,
            "folders": folders,
            "count": len(folders)
        }
    except Exception:
        logger.error("Failed to list folders")
        return {
            "success": False,
            "error": "Failed to list folders"
        }


@mcp.tool()
async def freshrss_list_subscriptions() -> Dict[str, Any]:
    """List all subscribed feeds with their folders."""
    try:
        client = await ensure_authenticated()
        subscription_list = await client.get_subscription_list()
        
        subscriptions = []
        for sub in subscription_list.subscriptions:
            folders = [cat.label for cat in sub.categories if cat.is_label]
            subscriptions.append({
                "title": sub.title,
                "feed_url": sub.feed_id,
                "id": sub.id,
                "folders": folders,
                "url": sub.url,
                "html_url": sub.htmlUrl,
                "icon_url": sub.iconUrl
            })
        
        return {
            "success": True,
            "subscriptions": subscriptions,
            "count": len(subscriptions)
        }
    except Exception:
        logger.error("Failed to list subscriptions")
        return {
            "success": False,
            "error": "Failed to list subscriptions"
        }


@mcp.tool()
async def freshrss_get_unread_count() -> Dict[str, Any]:
    """Get unread counts by feed and folder."""
    try:
        client = await ensure_authenticated()
        unread_counts = await client.get_unread_counts()
        
        # Organize counts by type
        feeds = []
        folders = []
        total_unread = 0
        
        for count in unread_counts:
            if count.id.startswith("feed/"):
                feeds.append({
                    "feed_url": count.id[5:],
                    "count": count.count
                })
            elif count.id.startswith("user/-/label/"):
                folders.append({
                    "folder": count.id.split("/")[-1],
                    "count": count.count
                })
            elif count.id == "user/-/state/com.google/reading-list":
                total_unread = count.count
        
        return {
            "success": True,
            "total_unread": total_unread,
            "feeds": feeds,
            "folders": folders
        }
    except Exception:
        logger.error("Failed to get unread counts")
        return {
            "success": False,
            "error": "Failed to get unread counts"
        }


@mcp.tool()
async def freshrss_get_articles(params: GetArticlesParams) -> Dict[str, Any]:
    """Fetch articles with various filters."""
    try:
        client = await ensure_authenticated()
        
        # Determine stream ID
        if params.starred_only:
            stream_id = "user/-/state/com.google/starred"
        elif params.folder:
            stream_id = f"user/-/label/{params.folder}"
        elif params.feed_url:
            stream_id = f"feed/{params.feed_url}"
        else:
            stream_id = "user/-/state/com.google/reading-list"
        
        # Set exclude target for unread only
        exclude_target = None if params.show_read else "user/-/state/com.google/read"
        
        # Fetch articles
        stream = await client.get_stream_contents(
            stream_id=stream_id,
            count=params.count,
            order="d" if params.order == "newest" else "o",
            exclude_target=exclude_target,
            continuation=params.continuation
        )
        
        # Format articles
        articles = []
        for article in stream.items:
            articles.append({
                "id": article.id,
                "title": article.title,
                "url": article.url,
                "content": article.content,
                "summary": article.summary,
                "author": article.author,
                "published": article.published.isoformat() if article.published else None,
                "feed_title": article.feed_title,
                "feed_url": article.feed_url,
                "is_read": article.is_read,
                "is_starred": article.is_starred,
                "labels": [cat for cat in article.categories if cat.startswith("user/-/label/")]
            })
        
        return {
            "success": True,
            "articles": articles,
            "count": len(articles),
            "has_more": stream.has_more,
            "continuation": stream.continuation
        }
    except Exception:
        logger.error("Failed to get articles")
        return {
            "success": False,
            "error": "Failed to get articles"
        }


@mcp.tool()
async def freshrss_mark_read(params: MarkArticlesParams) -> Dict[str, Any]:
    """Mark articles as read."""
    try:
        client = await ensure_authenticated()
        response = await client.mark_as_read(params.article_ids)
        
        return {
            "success": True,
            "message": f"Marked {len(params.article_ids)} article(s) as read",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to mark articles as read")
        return {
            "success": False,
            "error": "Failed to mark articles as read"
        }


@mcp.tool()
async def freshrss_mark_unread(params: MarkArticlesParams) -> Dict[str, Any]:
    """Mark articles as unread."""
    try:
        client = await ensure_authenticated()
        response = await client.mark_as_unread(params.article_ids)
        
        return {
            "success": True,
            "message": f"Marked {len(params.article_ids)} article(s) as unread",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to mark articles as unread")
        return {
            "success": False,
            "error": "Failed to mark articles as unread"
        }


@mcp.tool()
async def freshrss_star_article(params: MarkArticlesParams) -> Dict[str, Any]:
    """Star articles."""
    try:
        client = await ensure_authenticated()
        response = await client.star_article(params.article_ids)
        
        return {
            "success": True,
            "message": f"Starred {len(params.article_ids)} article(s)",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to star articles")
        return {
            "success": False,
            "error": "Failed to star articles"
        }


@mcp.tool()
async def freshrss_unstar_article(params: MarkArticlesParams) -> Dict[str, Any]:
    """Unstar articles."""
    try:
        client = await ensure_authenticated()
        response = await client.unstar_article(params.article_ids)
        
        return {
            "success": True,
            "message": f"Unstarred {len(params.article_ids)} article(s)",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to unstar articles")
        return {
            "success": False,
            "error": "Failed to unstar articles"
        }


@mcp.tool()
async def freshrss_add_label(params: AddLabelParams) -> Dict[str, Any]:
    """Add label to articles."""
    try:
        client = await ensure_authenticated()
        response = await client.add_label(params.article_ids, params.label)
        
        return {
            "success": True,
            "message": f"Added label '{params.label}' to {len(params.article_ids)} article(s)",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to add label")
        return {
            "success": False,
            "error": "Failed to add label"
        }

@mcp.tool()
async def freshrss_remove_label(params: AddLabelParams) -> Dict[str, Any]:
    """Remove label from articles."""
    try:
        client = await ensure_authenticated()
        response = await client.remove_label(params.article_ids, params.label)
        
        return {
            "success": True,
            "message": f"Removed label '{params.label}' from {len(params.article_ids)} article(s)",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to remove label")
        return {
            "success": False,
            "error": "Failed to remove label"
        }

@mcp.tool()
async def freshrss_subscribe(params: SubscribeParams) -> Dict[str, Any]:
    """Subscribe to a new feed."""
    try:
        client = await ensure_authenticated()
        response = await client.subscribe(
            feed_url=params.feed_url,
            title=params.title,
            folder=params.folder
        )
        
        return {
            "success": True,
            "message": f"Successfully subscribed to {params.feed_url}",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to subscribe")
        return {
            "success": False,
            "error": "Failed to subscribe"
        }


@mcp.tool()
async def freshrss_unsubscribe(params: UnsubscribeParams) -> Dict[str, Any]:
    """Unsubscribe from a feed."""
    try:
        client = await ensure_authenticated()
        response = await client.unsubscribe(params.feed_url)
        
        return {
            "success": True,
            "message": f"Successfully unsubscribed from {params.feed_url}",
            "status": response.status
        }
    except Exception:
        logger.error("Failed to unsubscribe")
        return {
            "success": False,
            "error": "Failed to unsubscribe"
        }


def main():
    """Run the MCP server."""
    import sys
    
    # Check for transport argument
    transport = "stdio"  # default
    port = 8000  # default port for HTTP
    
    if len(sys.argv) > 1:
        if sys.argv[1] == "--http":
            transport = "streamable-http"
            print(f"🚀 Starting FreshRSS MCP Server on http://localhost:{port}")
            print("📡 Available endpoints:")
            print(f"   • MCP (streamable HTTP): http://localhost:{port}/mcp")
            print("📋 MCP Tools: 13 tools available for FreshRSS management")
        elif sys.argv[1] == "--sse":
            transport = "sse"
            print(f"🚀 Starting FreshRSS MCP Server with SSE on port {port}")
        elif sys.argv[1] == "--stdio":
            transport = "stdio"
            # stdout is the protocol channel in stdio mode.
            print("🚀 Starting FreshRSS MCP Server with stdio transport", file=sys.stderr)
        elif sys.argv[1] in ["-h", "--help"]:
            print("FreshRSS MCP Server")
            print("Usage:")
            print("  freshrss-mcp [--http|--sse|--stdio]")
            print("  freshrss-mcp --http    # HTTP transport on port 8000")
            print("  freshrss-mcp --sse     # Server-Sent Events transport")
            print("  freshrss-mcp --stdio   # Standard I/O transport (default)")
            return
    
    # Configure logging level
    requested = os.getenv("LOG_LEVEL", "").strip().upper()
    log_level = {"WARN": "WARNING", "FATAL": "CRITICAL"}.get(requested, requested)
    # Uvicorn refuses to start with a level it does not know.
    if log_level not in ("CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "TRACE"):
        log_level = "INFO"
    # TRACE is Uvicorn's own level (it also traces ASGI messages). Python logging has none,
    # so the application logs at DEBUG, its most verbose level.
    logging.getLogger().setLevel(logging.DEBUG if log_level == "TRACE" else getattr(logging, log_level))
    if requested and log_level == "INFO" and requested != "INFO":
        logger.warning("Unknown LOG_LEVEL; using INFO")
    
    if transport == "streamable-http":
        # For HTTP transport, we need to set up the server differently
        import uvicorn
        
        # Create the HTTP app
        app = mcp.streamable_http_app()
        
        # Show startup logs
        logger.info(f"🚀 FreshRSS MCP Server starting on http://localhost:{port}")
        logger.info("📋 13 MCP tools loaded for FreshRSS management")
        
        # Use 0.0.0.0 when running in Docker to allow external connections
        host = "0.0.0.0" if os.getenv("DOCKER_CONTAINER", "").lower() == "true" else "localhost"
        
        uvicorn.run(
            app, 
            host=host, 
            port=port, 
            log_level=log_level.lower(),
            access_log=True
        )
    elif transport == "stdio":
        if len(sys.argv) > 1 and sys.argv[1] == "--stdio":
            logger.info("🚀 FreshRSS MCP Server starting with stdio transport")
        mcp.run(transport=transport)
    else:
        logger.info(f"🚀 FreshRSS MCP Server starting with {transport} transport")
        mcp.run(transport=transport)


if __name__ == "__main__":
    main()