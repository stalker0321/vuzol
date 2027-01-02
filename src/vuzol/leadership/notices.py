"""Receipt-bound corrections to a lead's earlier conversational reply."""
# ruff: noqa: RUF001

import uuid
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.leadership.persistence import LeadershipCommandReceipt, ManagedGoal
from vuzol.storage.models import TransactionalOutbox
from vuzol.telegram.projections import enqueue_chat_notice

_REASONS = {
    "notebook_full": "блокнот заполнен; сначала нужно заменить или забыть заметки",
    "sensitive_memory": "заметка содержит признаки секретных данных",
    "goal_paused": "цель на паузе; запуск работы запрещён",
    "goal_waiting": "цель ожидает ответа владельца",
    "goal_terminal": "цель уже завершена или отменена",
    "goal_version_mismatch": "состояние цели изменилось после подготовки ответа",
    "stale_version": "состояние цели изменилось после подготовки ответа",
    "expected_version_mismatch": "состояние цели изменилось после подготовки ответа",
    "action_not_delegated": "владелец не делегировал это действие",
    "delegation_revoked": "владелец отозвал разрешение",
    "delegation_expired": "срок разрешения владельца истёк",
    "unsupported_command": "эта команда не поддерживается",
    "unknown_effects_open": "не выяснены последствия операции вне рабочей копии задачи",
    "amendment_pending": "предыдущее изменение цели ещё ожидает применения",
    "project_task_running": "в проекте ещё есть незавершённая задача",
    "goal_parked": "цель отложена; сначала верни её",
    "goal_not_parkable": "эту цель нельзя отложить",
    "goal_live_blocks_return": "в проекте уже есть другая цель",
    "nothing_to_skip": "сейчас нет шага, который можно пропустить",
    "no_active_package": "сейчас нет плана в работе, пропускать нечего",
    "no_skippable_item": "сейчас нет шага, который можно пропустить",
    "owner_request_required": "это можно сделать только по твоей просьбе",
    "vocabulary_full": "словарь заполнен: сначала убери ненужные слова",
    "vocabulary_term_missing": "такого слова нет в словаре",
    "invalid_vocabulary_payload": "слово для словаря слишком длинное или содержит < >",
    "package_still_live": "текущий план ещё выполняется или стоит на паузе",
    "task_spec_stale": "пункт плана или версия цели изменились",
    "result_revision_stale": "результат относится к другой версии задания или плана",
    "result_commit_stale": "Сохранённый результат не совпадает с проверенным",
    "result_not_ready": "задача ещё не готова к приёмке",
    "validation_or_repair_pending": "проверки или исправления задачи ещё не закончены",
    "system_project_only": "эта операция есть только в проекте Vuzol, здесь доступны узлы",
    "server_op_unknown": "такой операции нет в списке разрешённых",
    "server_op_params_invalid": "для операции указаны недопустимые параметры",
    "server_op_reason_required": "не указано, зачем нужна операция, или пояснение слишком длинное",
    "server_op_pending": "такая операция уже одобрена и выполняется",
    "ops_proof_missing": "операция на сервере для этого шага ещё не выполнена",
    "detached_run_active": "в проекте уже идёт длинный прогон",
    "detached_run_batch_not_approved": "в одобренном плане нет шага с этой моделью для прогона",
    "detached_run_finished": "этот прогон уже закончился",
    "detached_run_invalid": "для прогона указаны недопустимые параметры",
    "detached_run_node_unknown": "такого узла нет",
    "detached_run_not_found": "такого прогона нет в проекте",
    "detached_run_not_resumable": "прогон нельзя продолжить: нет сохранённой точки",
    "compute_not_configured": "внешние вычисления на этом сервере не настроены",
    "compute_egress_unenforced": (
        "исполнитель не умеет ограничивать сеть задания, а владелец сервера этого не принял"
    ),
    "compute_job_invalid": "для внешнего запуска указаны недопустимые параметры",
    "compute_job_pending": "в проекте уже есть внешний запуск: он ждёт решения или работает",
    "compute_hardware_unknown": "такого железа нет в списке разрешённого",
    "compute_hardware_too_small": "выбранное железо слабее, чем нужно запуску",
    "compute_spend_cap_too_high": "предел расходов выше разрешённого на сервере",
    "compute_spend_cap_too_low": "предела расходов не хватит и на две минуты работы",
    "compute_secret_unknown": "такого секрета нет в списке доступных запускам",
    "compute_secret_in_request": "в запросе на запуск оказался секрет",
    "compute_egress_unknown": "такого набора разрешённых сайтов нет",
    "compute_host_not_allowed": "команда обращается к сайту не из разрешённого набора",
    "detached_run_topic_missing": "у цели нет темы, где показать ход прогона",
    "deliver_file_topic_missing": "у цели нет темы в Telegram для отправки файла",
    "deliver_file_path_invalid": "указан недопустимый путь к файлу",
    "deliver_file_not_found": "файл или папка для отправки не найдены",
    "deliver_file_empty": "файл или папка для отправки пусты",
    "deliver_file_too_large": "файл превышает максимально допустимый размер для передачи",
    "github_publisher_unconfigured": "публикатор GitHub не настроен на сервере",
    "github_topic_missing": "у цели нет темы в Telegram для подтверждения репозитория",
    "github_remote_exists": "для этого проекта уже подключён репозиторий GitHub",
    "github_remote_missing": "у проекта ещё не подключён репозиторий GitHub",
    "github_repo_name_invalid": (
        "недопустимое имя репозитория (допустимы латинские буквы в нижнем регистре, цифры и дефис)"
    ),
    "github_reason_required": "не указано пояснение, зачем создавать репозиторий",
    "github_secret_detected": (
        "в истории или новых коммитах найден потенциальный секрет — публикация заблокирована"
    ),
    "github_repo_pending": "запрос на создание репозитория уже одобрен и выполняется",
    "github_repo_missing": "репозиторий проекта на сервере недоступен",
    "github_commit_missing": "в репозитории нет коммита для отправки",
    "github_branch_invalid": "недопустимая ветка для отправки на GitHub",
    "github_ci_already_synced": (
        "результат сборки для этого коммита уже загружен; "
        "нужно исправить код и отправить новый коммит"
    ),
    "feature_disabled": "управление задачами через лида отключено",
}


async def command_notice(
    session: AsyncSession,
    receipt: LeadershipCommandReceipt,
    wakeup_id: uuid.UUID | None,
    goal: ManagedGoal | None,
) -> None:
    if wakeup_id is None:
        return
    source = await session.get(TransactionalOutbox, wakeup_id)
    if source is None or source.payload.get("wakeup_kind") != "owner_message":
        return
    text = None
    if receipt.status in {"denied", "stale", "unsupported"}:
        reason = _REASONS.get(receipt.reason or "")
        if reason is None:
            reason = (
                "решение устарело: состояние цели изменилось"
                if receipt.status == "stale"
                else "команда не прошла проверку условий выполнения"
            )
        text = f"Уточнение к моему ответу: действие не выполнено — {reason}."
    elif receipt.command_name in {"amend_goal", "request_revision"} and goal is not None:
        amendment = goal.constraints.get("pending_amendment") or goal.constraints.get(
            "queued_amendment"
        )
        if amendment:
            from vuzol.leadership.evidence import package_has_unknown_effects

            external = goal.current_package_id is not None and await package_has_unknown_effects(
                session, goal.current_package_id
            )
            reason = (
                "не выяснены последствия операции вне рабочей копии задачи"
                if external
                else "нужно дождаться завершения текущего плана"
                if amendment["inflight_policy"] == "queue"
                else "нужно дождаться остановки текущей задачи и сверки состояния"
            )
            text = (
                "Уточнение к моему ответу: изменение цели сохранено, "
                f"но ещё не применено — {reason}."
            )
    if text:
        await enqueue_chat_notice(
            session,
            chat_id=source.payload.get("chat_id"),
            thread_id=source.payload.get("message_thread_id"),
            key=f"lead:command-notice:{receipt.id}",
            text=text,
        )


async def reject_saved_commands(
    session: AsyncSession,
    goal: ManagedGoal,
    wakeup_id: uuid.UUID,
    decision: dict[str, Any],
    reason: str,
) -> None:
    from sqlalchemy import select

    from vuzol.leadership.actor import Actor, server_agent_principal
    from vuzol.leadership.commands import CommandStatus, LeadCommand, payload_hash
    from vuzol.leadership.service import _Outcome, _store

    source = await session.get(TransactionalOutbox, wakeup_id)
    if source is None or source.payload.get("wakeup_kind") != "owner_message":
        return
    actor = Actor.agent(server_agent_principal(goal.project_id), "worker")
    for raw in decision.get("commands", []):
        key = raw["idempotency_key"]
        existing = await session.scalar(
            select(LeadershipCommandReceipt).where(
                LeadershipCommandReceipt.actor_kind == "agent",
                LeadershipCommandReceipt.actor_subject == actor.subject,
                LeadershipCommandReceipt.idempotency_key == key,
            )
        )
        if existing is not None:
            continue
        command = LeadCommand(
            name=raw["name"],
            project_id=goal.project_id,
            goal_id=goal.id,
            expected_version=raw["expected_version"],
            idempotency_key=key,
            payload=raw["payload"],
            reason=raw.get("reason", ""),
        )
        await _store(
            session,
            actor,
            command,
            payload_hash(command),
            _Outcome(CommandStatus.STALE, reason, {}, goal),
            source_wakeup_id=wakeup_id,
        )


async def planner_failure_notice(
    session: AsyncSession, goal: ManagedGoal, key: str, reason: str
) -> None:
    from vuzol.leadership.card import model_failure_text
    from vuzol.storage.models import ProjectDiscussionSession

    topic = await session.get(ProjectDiscussionSession, goal.discussion_session_id)
    if topic is None:
        return
    from vuzol.leadership.planning import LEAD_HANDLED_FAILURES

    if reason in LEAD_HANDLED_FAILURES:
        handled = {
            "current_task_unfinished": "новый план подождёт: текущая задача ещё не завершена",
            "amendment_pending": "новый план подождёт: изменение цели ждёт конца текущей работы",
            "planner_head_changed": "код изменился, пока готовился план",
            "planner_output_truncated": "ответ планировщика оборвался",
        }.get(reason, "план пришёл с ошибкой и не принят")
        await enqueue_chat_notice(
            session,
            chat_id=topic.chat_id,
            thread_id=topic.message_thread_id,
            key=f"{key}:notice",
            text=f"⏳ Планировщик: {handled}. Руководитель продолжит сам, отвечать не нужно.",
            # One line per goal edited in place: repeated failures never pile up.
            projection_role=f"lp:{uuid.uuid5(goal.id, 'lead-handled').hex}",
            revision=goal.version,
        )
        return
    reasons = {
        "source_repository_unavailable": "не удалось безопасно прочитать исходный код",
        "work_package_limit_reached": "достигнут твой лимит пакетов работы",
        "work_item_limit_reached": "в плане больше задач, чем разрешает твой лимит",
        "active_package_exists": "в проекте ещё открыт предыдущий пакет работ",
    }
    detail = reasons.get(reason, "планировщик не смог подготовить план")
    await enqueue_chat_notice(
        session,
        chat_id=topic.chat_id,
        thread_id=topic.message_thread_id,
        key=f"{key}:notice",
        text=model_failure_text(reason)
        or (
            f"Планировщик: {detail}. Напиши «продолжай», чтобы попробовать снова, "
            "или скажи, что изменить."
        ),
        projection_role=f"lp:{uuid.uuid5(goal.id, key).hex}",
        revision=1,
    )
