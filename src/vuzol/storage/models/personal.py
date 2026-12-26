"""Personal inbox, assistant entries, and monitor tables."""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Computed,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, TSVECTOR, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from vuzol.storage.base import Base
from vuzol.storage.models._common import IdentityMixin, TimestampMixin


class InboxMessage(IdentityMixin, Base):
    """One message the owner sent to the bot in private: the raw inbox input."""

    __tablename__ = "inbox_messages"
    __table_args__ = (UniqueConstraint("chat_id", "message_id", name="uq_inbox_message"),)

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    body: Mapped[str | None] = mapped_column(Text)
    # Channel/author of a forwarded post and its public link, when Telegram says.
    forward_label: Mapped[str | None] = mapped_column(String(300))
    forward_url: Mapped[str | None] = mapped_column(String(500))
    urls: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    attachments: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    media_group_id: Mapped[str | None] = mapped_column(String(100))
    reply_to_message_id: Mapped[int | None] = mapped_column(BigInteger)
    transcript: Mapped[str | None] = mapped_column(Text)
    batch_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class InboxCategory(Base):
    """The owner's catalog also instructs the model where each record belongs."""

    __tablename__ = "inbox_categories"
    __table_args__ = (
        CheckConstraint("slug ~ '^[a-z]+(-[a-z]+)*$'", name="slug_format"),
        CheckConstraint("created_by IN ('seed', 'model')", name="created_by"),
    )

    slug: Mapped[str] = mapped_column(String(30), primary_key=True)
    name: Mapped[str] = mapped_column(String(100), nullable=False)
    emoji: Mapped[str] = mapped_column(String(30), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    created_by: Mapped[str] = mapped_column(String(10), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class InboxItem(IdentityMixin, TimestampMixin, Base):
    """A knowledge-base record built from inbox messages: an event, a book, a repo..."""

    __tablename__ = "inbox_items"
    __table_args__ = (
        Index("ix_inbox_items_owner_kind", "owner_user_id", "kind"),
        Index("ix_inbox_items_event_start", "event_start"),
        Index("ix_inbox_items_search", "search", postgresql_using="gin"),
        UniqueConstraint("batch_id", "ordinal", name="uq_inbox_item_batch"),
        CheckConstraint("todo_state IN ('open', 'done', 'dropped')", name="todo_state"),
    )

    owner_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    batch_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    kind: Mapped[str] = mapped_column(
        String(30), ForeignKey("inbox_categories.slug"), nullable=False
    )
    category: Mapped[InboxCategory] = relationship(lazy="selectin")
    title: Mapped[str] = mapped_column(String(300), nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False, default="")
    tags: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    fields: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    event_start: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    event_end: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # What the card was built from: post text, page/repo excerpts. Reused for questions.
    evidence: Mapped[str] = mapped_column(Text, nullable=False, default="")
    answers: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    removed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # open | done | dropped; null for a record that is not a todo.
    todo_state: Mapped[str | None] = mapped_column(String(10))
    due_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    done_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    todo_important: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    search: Mapped[str] = mapped_column(
        TSVECTOR,
        Computed(
            "to_tsvector('simple', kind || ' ' || title || ' ' || summary || ' ' "
            "|| tags::text || ' ' || fields::text)",
            persisted=True,
        ),
    )


class InboxLink(IdentityMixin, Base):
    """A bot message in the private chat and the record it shows, for replies."""

    __tablename__ = "inbox_links"
    __table_args__ = (UniqueConstraint("chat_id", "message_id", name="uq_inbox_link"),)

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("inbox_items.id", ondelete="CASCADE"), nullable=False, index=True
    )


class AssistantEntry(IdentityMixin, Base):
    """One turn in the assistant topic: the owner's words, or a reply with a dispatch plan."""

    __tablename__ = "assistant_entries"
    __table_args__ = (
        Index("ix_assistant_entries_topic", "chat_id", "message_thread_id", "created_at"),
        UniqueConstraint("chat_id", "telegram_message_id", name="uq_assistant_entry_message"),
    )

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    role: Mapped[str] = mapped_column(String(10), nullable=False)  # owner | assistant
    body: Mapped[str] = mapped_column(Text, nullable=False)
    telegram_message_id: Mapped[int | None] = mapped_column(BigInteger)
    reply_to_message_id: Mapped[int | None] = mapped_column(BigInteger)
    # Tasks for project leads, sent only on the owner's button.
    dispatches: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    # pending | sent | editing | superseded; null for a turn without dispatches.
    plan_status: Mapped[str | None] = mapped_column(String(12))
    # A project the plan creates: the proposal, then its topic and setup state.
    new_project: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    # What the assistant proposes from new mail (an event, a reminder), each done on a button.
    offers: Mapped[list[dict[str, Any]] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class MonitorEvent(IdentityMixin, Base):
    """Public evidence, including cheap-rule rejections for inspection."""

    __tablename__ = "monitor_events"
    __table_args__ = (
        UniqueConstraint("source_id", "external_id", name="uq_monitor_event_source_external"),
        CheckConstraint("char_length(excerpt) <= 4000", name="excerpt_length"),
        CheckConstraint("state IN ('new', 'dropped', 'classified', 'digested')", name="state"),
        CheckConstraint("relevance >= 0 AND relevance <= 1", name="relevance"),
        Index("ix_monitor_events_state", "state", "fetched_at"),
        Index("ix_monitor_events_url", "url"),
    )

    source_id: Mapped[str] = mapped_column(String(100), nullable=False)
    external_id: Mapped[str] = mapped_column(Text, nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    excerpt: Mapped[str] = mapped_column(Text, nullable=False)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    state: Mapped[str] = mapped_column(String(12), nullable=False, default="new")
    relevance: Mapped[float | None] = mapped_column(Float)
    summary: Mapped[str | None] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    digested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Owner 2026-11-25: what it offers and why it matters, behind «подробнее».
    details: Mapped[str | None] = mapped_column(Text)
    # like | dislike, from the buttons under the news; both teach the classifier.
    feedback: Mapped[str | None] = mapped_column(String(8))
    saved: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    message_id: Mapped[int | None] = mapped_column(BigInteger)


class MonitorProfile(IdentityMixin, Base):
    """Owner 2026-11-26: the news interests, rebuilt from the owner's verdicts every few days."""

    __tablename__ = "monitor_profiles"
    __table_args__ = (Index("ix_monitor_profiles_created", "created_at"),)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    interests: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
    # What changed against the previous profile, as told to the owner.
    changes: Mapped[str] = mapped_column(Text, nullable=False)


class MonitorSourceFetch(Base):
    """Successful fetch cursor, persisted across interpreter restarts."""

    __tablename__ = "monitor_source_fetches"

    source_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class MonitorDigest(Base):
    """Reserve before sending; an uncertain Telegram effect is never replayed."""

    __tablename__ = "monitor_digests"

    key: Mapped[str] = mapped_column(String(160), primary_key=True)
    state: Mapped[str] = mapped_column(String(12), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    event_ids: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
