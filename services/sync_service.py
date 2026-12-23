import logging
from sqlalchemy.orm import Session
from models import SyncLog, SyncConfig
from services.tally_service import TallyService
from services.dynamic_db_engine import DynamicDbEngine

logger = logging.getLogger(__name__)

# In-memory live status for instant, non-blocking UI polling
LIVE_SYNC_STATE = {}
LIVE_PROGRESS_STATE = {}

class SyncService:
    def __init__(self, db: Session, host: str, port: int):
        self.db = db
        self.tally_service = TallyService(host, port)
        self.db_engine = DynamicDbEngine(db)

    def run_sync(self, connection_name=None, log_id=None, test_data_dict=None, target_end_alter_id=None):
        request_payload = None
        
        # If log_id is not provided (e.g., from scheduler), create one
        if not log_id:
            log_entry = SyncLog(
                connection_name=connection_name,
                status="IN_PROGRESS", 
                message="Sync started.", 
                records_fetched=0
            )
            self.db.add(log_entry)
            self.db.commit()
            self.db.refresh(log_entry)
            log_id = log_entry.id

        if connection_name:
            from datetime import datetime as _dt
            LIVE_SYNC_STATE[connection_name] = {
                "status": "IN_PROGRESS",
                "records_fetched": 0,
                "last_alter_id": 0,
                "timestamp": _dt.now().isoformat(),
            }
        if log_id:
            LIVE_PROGRESS_STATE[log_id] = {
                "log_id": log_id,
                "status": "IN_PROGRESS",
                "records_fetched": 0,
                "message": "Sync started.",
            }
            
        local_db = None
        # Keep failure logging safe even when setup fails before sync counters
        # and batch metadata are initialized.
        total_records = 0
        total_inserted = 0
        total_updated = 0
        total_duplicates = 0
        total_failed = 0
        total_skipped = 0
        table_name_used = ""
        columns_count_used = 0
        sample_inserted = []
        sample_updated = []
        sample_duplicates = []
        sample_failed = []
        sync_start_time = ""
        prev_alter_id = 0
        max_alter_id = 0
        try:
            logger.info(f"Starting Tally synchronization for log_id: {log_id}...")
            
            # Fetch config from local SQLite
            from database.config import LocalSessionLocal
            local_db = LocalSessionLocal()
            if connection_name:
                config = local_db.query(SyncConfig).filter(SyncConfig.connection_name == connection_name).first()
            else:
                config = local_db.query(SyncConfig).first()
                
            if not config:
                # Fallback: check target database's sync_config table
                try:
                    from models import RemoteSyncConfig
                    if connection_name:
                        config = self.db.query(RemoteSyncConfig).filter(RemoteSyncConfig.connection_name == connection_name).first()
                    else:
                        config = self.db.query(RemoteSyncConfig).first()
                except Exception:
                    pass

            if not config:
                raise Exception("No sync configuration found. Please validate connection in the UI.")
                
            report_name = config.report_name or "Unknown Report"
            request_payload = config.request_xml
            
            # Update log with request payload if available
            import datetime as _dt_clean
            cutoff_dt = _dt_clean.datetime.now() - _dt_clean.timedelta(days=3)
            try:
                self.db.query(SyncLog).filter(SyncLog.timestamp < cutoff_dt).delete(synchronize_session=False)
                self.db.commit()
            except Exception as _ce:
                logger.debug(f"3-day log cleanup notice: {_ce}")

            log_entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
            if log_entry:
                import datetime as _dt_init
                log_entry.start_time = _dt_init.datetime.now()
                self.db.commit()
            
            if not request_payload:
                logger.warning("No request_xml found in config. Cannot perform streaming sync without XML request.")
                raise Exception("No request_xml found in config.")
                
            last_alter_id = config.last_alter_id or 0
            
            # If this is a dependent child table (individual_entity='No' and primary_table='No'),
            # use the start last_alter_id from its Primary Table connection to prevent data mismatch.
            raw_ind = getattr(config, "individual_entity", True)
            is_ind = raw_ind if isinstance(raw_ind, bool) else str(raw_ind or "Yes").strip().lower() == "yes"
            is_child_table = (
                not is_ind
                and str(getattr(config, "primary_table", "Yes") or "Yes").strip().lower() == "no"
                and bool(getattr(config, "primary_connection_name", None))
            )
            if is_child_table:
                primary_cfg = local_db.query(SyncConfig).filter(
                    SyncConfig.connection_name == config.primary_connection_name
                ).first()
                if primary_cfg:
                    last_alter_id = primary_cfg.last_alter_id or 0
                    p_report = primary_cfg.report_name or report_name
                    p_db_max = self.db_engine.get_max_alter_id(p_report, company_name=primary_cfg.company_name)
                    if p_db_max > last_alter_id:
                        last_alter_id = p_db_max
                    logger.info(f"Child table '{config.connection_name}' using Primary '{primary_cfg.connection_name}' start Alter ID: {last_alter_id}")
            else:
                # Dynamically fetch max alter ID from the actual data table with company_name filter
                db_max_alter_id = self.db_engine.get_max_alter_id(report_name, company_name=config.company_name)
                if db_max_alter_id > last_alter_id:
                    last_alter_id = db_max_alter_id
                    logger.info(f"Using actual max alter ID {last_alter_id} from database table for company {config.company_name}.")
                
            effective_start_alter_id = last_alter_id
            orig_xml = (test_data_dict.get('request_xml') if test_data_dict and test_data_dict.get('request_xml') else config.request_xml) or ""
            if last_alter_id == 0 and "{LAST_ALTER_ID}" in orig_xml and config.company_name:
                try:
                    import re as _re
                    entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
                    if entry and entry.status == "IN_PROGRESS":
                        entry.message = "Fetching first Alter ID from Tally..."
                        self.db.commit()
                    first_alter_xml = (
                        "<ENVELOPE>"
                        "<HEADER><VERSION>1</VERSION><TALLYREQUEST>EXPORT</TALLYREQUEST><TYPE>DATA</TYPE><ID>getfirstalterid</ID></HEADER>"
                        "<BODY><DESC><STATICVARIABLES><SVEXPORTFORMAT>XML</SVEXPORTFORMAT>"
                        f"<SVCURRENTCOMPANY>{config.company_name}</SVCURRENTCOMPANY>"
                        "</STATICVARIABLES></DESC></BODY></ENVELOPE>"
                    )
                    first_resp = self.tally_service._send_request(first_alter_xml)
                    first_match = _re.search(r"<GETFIRSTALTERID>\s*(\d+)\s*</GETFIRSTALTERID>", first_resp or "", _re.IGNORECASE)
                    if first_match:
                        first_id = int(first_match.group(1))
                        effective_start_alter_id = max(0, first_id - 1)
                        logger.info(f"Fetched GETFIRSTALTERID={first_id}; starting from {effective_start_alter_id}")
                except Exception as first_err:
                    logger.warning(f"Failed to fetch GETFIRSTALTERID, falling back to 0: {first_err}")

            if "{LAST_ALTER_ID}" in request_payload:
                request_payload = request_payload.replace("{LAST_ALTER_ID}", str(effective_start_alter_id))
                logger.info(f"Replaced {{LAST_ALTER_ID}} with {effective_start_alter_id}")

            if "{END_ALTER_ID}" in request_payload:
                end_alter_id_val = 999999999
                request_payload = request_payload.replace("{END_ALTER_ID}", str(end_alter_id_val))
                logger.info(f"Replaced {{END_ALTER_ID}} with {end_alter_id_val}")
                
            if "{COMPANY_NAME}" in request_payload and config.company_name:
                request_payload = request_payload.replace("{COMPANY_NAME}", config.company_name)
                logger.info(f"Replaced {{COMPANY_NAME}} with {config.company_name}")
            
            import json
            filters = {}
            if test_data_dict and test_data_dict.get('dynamic_filters'):
                filters = test_data_dict['dynamic_filters']
            elif config.dynamic_filters:
                try:
                    filters = json.loads(config.dynamic_filters)
                except Exception:
                    pass
                    
            for k, v in filters.items():
                placeholder = f"{{{k}}}"
                if placeholder in request_payload:
                    request_payload = request_payload.replace(placeholder, str(v))
                    logger.info(f"Replaced {placeholder} with {v}")
                    
            unique_key = test_data_dict.get('unique_key_field') if test_data_dict else config.unique_key_field
            
            # Fetch non-overlapping Alter ID ranges of 500 integer values.
            has_end_alter = "{END_ALTER_ID}" in orig_xml
            chunk_size = 500

            def _set_live_message(msg: str):
                try:
                    entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
                    if entry and entry.status == "IN_PROGRESS":
                        entry.message = msg
                        self.db.commit()
                except Exception:
                    pass

            report_label = config.report_name or config.connection_name or "data"

            def _iter_chunked_records():
                if not has_end_alter or last_alter_id == 0:
                    _set_live_message(f"Fetching {report_label} from Tally (from Alter ID {effective_start_alter_id})...")
                    stream = self.tally_service._send_request_stream(request_payload)
                    yield from self.tally_service.parse_xml_iteratively(stream)
                    return

                tpl = orig_xml
                if "{COMPANY_NAME}" in tpl and config.company_name:
                    tpl = tpl.replace("{COMPANY_NAME}", config.company_name)
                for fk, fv in filters.items():
                    ph = f"{{{fk}}}"
                    if ph in tpl:
                        tpl = tpl.replace(ph, str(fv))

                chunk_start = effective_start_alter_id
                range_num = 0
                aggregate_stats = None
                while True:
                    if target_end_alter_id is not None:
                        if chunk_start >= target_end_alter_id:
                            break
                        chunk_end = min(chunk_start + chunk_size, target_end_alter_id)
                    else:
                        chunk_end = chunk_start + chunk_size
                    range_record_count = 0
                    range_max_alter_id = 0
                    chunk_payload = tpl.replace("{LAST_ALTER_ID}", str(chunk_start)).replace("{END_ALTER_ID}", str(chunk_end))
                    range_num += 1
                    logger.info(f"Fetching Alter ID range #{range_num}: {chunk_start + 1}-{chunk_end}")
                    _set_live_message(f"Fetching {report_label} from Tally (Alter ID {chunk_start + 1}-{chunk_end})...")
                    stream = self.tally_service._send_request_stream(chunk_payload)
                    for rec, ent in self.tally_service.parse_xml_iteratively(stream):
                        range_record_count += 1
                        if isinstance(rec, dict):
                            for ak in ("ALTERID", "alter_id", "AlterId", "alterid"):
                                if ak in rec and str(rec[ak]).strip().isdigit():
                                    val = int(str(rec[ak]).strip())
                                    if val > range_max_alter_id:
                                        range_max_alter_id = val
                                    break
                        yield rec, ent
                    if range_record_count == 0 and target_end_alter_id is None:
                        logger.info(f"Alter ID range #{range_num} ({chunk_start + 1}-{chunk_end}) returned 0 records; stopping batch sync.")
                        break
                    if range_max_alter_id > 0 and range_max_alter_id <= chunk_start and target_end_alter_id is None:
                        logger.info(f"Alter ID range #{range_num} ({chunk_start + 1}-{chunk_end}) returned max Alter ID {range_max_alter_id} <= {chunk_start} (Tally ignored Alter ID filter); stopping batch sync.")
                        break
                    chunk_stats = getattr(self.tally_service, "last_xml_stats", {}) or {}
                    if aggregate_stats is None:
                        aggregate_stats = {
                            key: 0 for key in (
                                "total_xml_records", "fetched", "valid_records", "invalid_records",
                                "empty_named_fields", "malformed_pairs_removed", "malformed_tokens_removed",
                            )
                        }
                        aggregate_stats.update({
                            "parent_record_name": "", "sample_records": [], "sample_invalid_records": [],
                            "malformed_examples": [], "field_audit": {},
                        })
                    for key in (
                        "total_xml_records", "fetched", "valid_records", "invalid_records",
                        "empty_named_fields", "malformed_pairs_removed", "malformed_tokens_removed",
                    ):
                        aggregate_stats[key] += int(chunk_stats.get(key, 0) or 0)
                    if chunk_stats.get("parent_record_name"):
                        aggregate_stats["parent_record_name"] = chunk_stats["parent_record_name"]
                    for sample_key in ("sample_records", "sample_invalid_records", "malformed_examples"):
                        room = 10 - len(aggregate_stats[sample_key])
                        if room > 0:
                            aggregate_stats[sample_key].extend((chunk_stats.get(sample_key) or [])[:room])
                    for field_name, field_values in (chunk_stats.get("field_audit") or {}).items():
                        combined = aggregate_stats["field_audit"].setdefault(field_name, {
                            "empty": 0, "filled": 0, "total": 0, "empty_example": "",
                            "filled_example": "", "sample_value": "", "record_id": "",
                        })
                        for count_key in ("empty", "filled", "total"):
                            combined[count_key] += int(field_values.get(count_key, 0) or 0)
                        for example_key in ("empty_example", "filled_example", "sample_value", "record_id"):
                            if not combined[example_key] and field_values.get(example_key):
                                combined[example_key] = field_values[example_key]
                    range_log = SyncLog(
                        connection_name=config.connection_name,
                        status="SUCCESS",
                        message=f"Alter ID range #{range_num}: {chunk_start + 1}-{chunk_end} ({range_record_count} records fetched)",
                        records_fetched=range_record_count,
                        start_alter_id=chunk_start + 1,
                        end_alter_id=chunk_end,
                        start_time=_dt.datetime.now(),
                        end_time=_dt.datetime.now(),
                    )
                    self.db.add(range_log)
                    self.db.commit()
                    chunk_start = chunk_end
                if aggregate_stats is not None:
                    self.tally_service.last_xml_stats = aggregate_stats
            
            # Parse and insert dynamically in chunks
            batch_size = 500
            # Key: entity_name → list of records for that entity
            entity_batches: dict = {}
            deleted_keys_by_entity: dict = {}
            total_records = 0
            total_inserted = 0
            total_updated = 0
            total_duplicates = 0
            total_failed = 0
            total_skipped = 0
            batch_num = 0
            batch_prev_alter_id = last_alter_id
            table_name_used = ""
            columns_count_used = 0
            sample_inserted = []
            sample_updated = []
            sample_duplicates = []
            sample_failed = []
            prev_alter_id = last_alter_id
            max_alter_id = last_alter_id
            import datetime as _dt
            sync_start_time = _dt.datetime.now().strftime("%Y-%m-%d %I:%M:%S %p")
            preview_data = None
            first_entity = None
            
            for item_data, entity_name in _iter_chunked_records():
                if first_entity is None:
                    first_entity = entity_name
                
                if entity_name not in entity_batches:
                    entity_batches[entity_name] = []
                entity_batches[entity_name].append(item_data)
                
                # Update progress every 1000 rows
                batch_total = sum(len(b) for b in entity_batches.values())
                if batch_total % 1000 == 0:
                    log_entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
                    if log_entry:
                        log_entry.message = f"Syncing... Batch #{batch_num} saved ({total_records:,} rows processed)"
                        log_entry.records_fetched = total_records + batch_total
                        self.db.commit()
                        
                # Track max alter id dynamically across any column containing 'ALTERID'
                for key, val in item_data.items():
                    if "ALTERID" in key.upper():
                        try:
                            aid = int(val)
                            if aid > max_alter_id:
                                max_alter_id = aid
                        except (ValueError, TypeError):
                            pass
                
                # Flush the batch for this specific entity when it reaches batch_size
                if len(entity_batches[entity_name]) >= batch_size:
                    batch = entity_batches[entity_name]
                    
                    if total_records == 0 and entity_name == first_entity:
                        xml_parts = ["<PREVIEW>"]
                        for item in batch[:20]:
                            xml_parts.append("  <RECORD>")
                            for k, v in item.items():
                                safe_k = ''.join(c for c in k if c.isalnum() or c == '_')
                                xml_parts.append(f"    <{safe_k}>{v}</{safe_k}>")
                            xml_parts.append("  </RECORD>")
                        xml_parts.append("</PREVIEW>")
                        preview_data = "\n".join(xml_parts)
                    
                    sync_res = self.db_engine.sync_data(report_name, entity_name, batch, unique_key_field=unique_key, company_name=config.company_name, already_cleared_keys=deleted_keys_by_entity.setdefault(entity_name, set()))
                    if isinstance(sync_res, dict):
                        if sync_res.get("table_name"):
                            table_name_used = sync_res["table_name"]
                        if sync_res.get("columns_count"):
                            columns_count_used = sync_res["columns_count"]
                        total_inserted += sync_res.get("inserted", 0)
                        total_updated += sync_res.get("updated", 0)
                        total_duplicates += sync_res.get("duplicates", 0)
                        total_failed += sync_res.get("failed", 0)
                        total_skipped += sync_res.get("skipped_records", 0)
                        for s in sync_res.get("sample_inserted", []):
                            if len(sample_inserted) < 2 and s not in sample_inserted:
                                sample_inserted.append(s)
                        for s in sync_res.get("sample_updated", []):
                            if len(sample_updated) < 3 and s not in sample_updated:
                                sample_updated.append(s)
                        for s in sync_res.get("sample_duplicates", []):
                            if len(sample_duplicates) < 3 and s not in sample_duplicates:
                                sample_duplicates.append(s)
                        for s in sync_res.get("sample_failed", []):
                            if len(sample_failed) < 3 and s not in sample_failed:
                                sample_failed.append(s)
                    else:
                        total_inserted += len(batch)
                    total_records += len(batch)
                    logger.info(f"[{entity_name}] Inserted batch of {len(batch)} records. Total: {total_records}")
                    if connection_name and connection_name in LIVE_SYNC_STATE:
                        LIVE_SYNC_STATE[connection_name]["records_fetched"] = total_records
                    entity_batches[entity_name] = []

                    log_entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
                    batch_num += 1
                    if batch_num == 1 and batch_prev_alter_id == 0 and batch:
                        first_rec = batch[0]
                        for ak in ("VOUCHERALTERID", "ALTERID"):
                            if ak in first_rec and str(first_rec[ak]).strip().isdigit():
                                batch_prev_alter_id = int(str(first_rec[ak]).strip())
                                break
                    batch_log = SyncLog(
                        connection_name=config.connection_name,
                        status="SUCCESS",
                        message=f"Batch #{batch_num}: {len(batch)} records saved (Total: {total_records:,})",
                        records_fetched=total_records,
                        start_alter_id=batch_prev_alter_id,
                        end_alter_id=max_alter_id,
                        start_time=log_entry.start_time if log_entry else _dt.datetime.now(),
                        end_time=_dt.datetime.now(),
                    )
                    batch_prev_alter_id = max_alter_id
                    self.db.add(batch_log)
                    if log_entry:
                        log_entry.message = f"Syncing... Batch #{batch_num} saved ({total_records:,} rows processed)"
                        log_entry.records_fetched = total_records
                        log_entry.start_alter_id = prev_alter_id
                        log_entry.end_alter_id = max_alter_id
                    self.db.commit()
                    if max_alter_id > (config.last_alter_id or 0):
                        config.last_alter_id = max_alter_id
                        local_db.commit()
            
            # Process remaining items in all entity batches
            for ename, batch in entity_batches.items():
                if not batch:
                    continue
                if total_records == 0 and ename == first_entity:
                    xml_parts = ["<PREVIEW>"]
                    for item in batch[:20]:
                        xml_parts.append("  <RECORD>")
                        for k, v in item.items():
                            safe_k = ''.join(c for c in k if c.isalnum() or c == '_')
                            xml_parts.append(f"    <{safe_k}>{v}</{safe_k}>")
                        xml_parts.append("  </RECORD>")
                    xml_parts.append("</PREVIEW>")
                    preview_data = "\n".join(xml_parts)
                sync_res = self.db_engine.sync_data(report_name, ename, batch, unique_key_field=unique_key, company_name=config.company_name, already_cleared_keys=deleted_keys_by_entity.setdefault(ename, set()))
                if isinstance(sync_res, dict):
                    if sync_res.get("table_name"):
                        table_name_used = sync_res["table_name"]
                    if sync_res.get("columns_count"):
                        columns_count_used = sync_res["columns_count"]
                    total_inserted += sync_res.get("inserted", 0)
                    total_updated += sync_res.get("updated", 0)
                    total_duplicates += sync_res.get("duplicates", 0)
                    total_failed += sync_res.get("failed", 0)
                    total_skipped += sync_res.get("skipped_records", 0)
                    for s in sync_res.get("sample_inserted", []):
                        if len(sample_inserted) < 2 and s not in sample_inserted:
                            sample_inserted.append(s)
                    for s in sync_res.get("sample_updated", []):
                        if len(sample_updated) < 3 and s not in sample_updated:
                            sample_updated.append(s)
                    for s in sync_res.get("sample_duplicates", []):
                        if len(sample_duplicates) < 3 and s not in sample_duplicates:
                            sample_duplicates.append(s)
                    for s in sync_res.get("sample_failed", []):
                        if len(sample_failed) < 3 and s not in sample_failed:
                            sample_failed.append(s)
                else:
                    total_inserted += len(batch)
                total_records += len(batch)
                logger.info(f"[{ename}] Final batch of {len(batch)} records. Total: {total_records}")
                
            # Update last alter id & last_sync_time in local SQLite config and remote sync_config
            import datetime as _dt_sync
            now_dt = _dt_sync.datetime.now()
            config.last_sync_time = now_dt
            if max_alter_id > (config.last_alter_id or 0):
                config.last_alter_id = max_alter_id
                logger.info(f"Updated last_alter_id to {max_alter_id}")
            local_db.commit()
            try:
                from models import RemoteSyncConfig
                remote_cfg = self.db.query(RemoteSyncConfig).filter(RemoteSyncConfig.connection_name == config.connection_name).first()
                if remote_cfg:
                    remote_cfg.last_sync_time = now_dt
                    if max_alter_id > (remote_cfg.last_alter_id or 0):
                        remote_cfg.last_alter_id = max_alter_id
                    self.db.commit()
            except Exception as e:
                logger.debug(f"Could not mirror last_alter_id to remote sync_config: {e}")
            
            # Log success
            log_entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
            if log_entry:
                from sqlalchemy.sql import func
                xml_stats = getattr(self.tally_service, "last_xml_stats", {}) or {}
                total_xml = xml_stats.get("total_xml_records", total_records)
                fetched_xml = xml_stats.get("fetched", total_records)
                valid_xml = xml_stats.get("valid_records", total_records)
                invalid_xml = xml_stats.get("invalid_records", 0)
                empty_fields = xml_stats.get("empty_named_fields", 0)
                malformed_pairs = xml_stats.get("malformed_pairs_removed", 0)
                malformed_tokens = xml_stats.get("malformed_tokens_removed", getattr(self.tally_service, "last_blank_tags_removed", 0))

                upd_str = f" (e.g. {', '.join(sample_updated)})" if total_updated > 0 and sample_updated else ""
                dup_str = f" (e.g. {', '.join(sample_duplicates)})" if total_duplicates > 0 and sample_duplicates else ""
                fail_str = f" (e.g. {', '.join(sample_failed)})" if total_failed > 0 and sample_failed else ""

                log_entry.status = "SUCCESS"
                if total_records > 0:
                    import json as _json
                    import datetime as _dt
                    sync_end_time = _dt.datetime.now().strftime("%Y-%m-%d %I:%M:%S %p")
                    audit_payload = {
                        "audit_version": 2,
                        "xml": {
                            "total_xml_records": total_xml,
                            "fetched": fetched_xml,
                            "valid_records": valid_xml,
                            "invalid_records": invalid_xml,
                            "empty_named_fields": empty_fields,
                            "malformed_pairs_removed": malformed_pairs,
                            "malformed_tokens_removed": malformed_tokens,
                            "parent_record_name": xml_stats.get("parent_record_name", ""),
                            "sample_records": xml_stats.get("sample_records", []),
                            "sample_invalid_records": xml_stats.get("sample_invalid_records", []),
                            "malformed_examples": xml_stats.get("malformed_examples", []),
                            "field_audit": xml_stats.get("field_audit", {}),
                        },
                        "db": {
                            "table_name": table_name_used or "N/A",
                            "columns_count": columns_count_used,
                            "inserted": total_inserted,
                            "updated": total_updated,
                            "duplicates": total_duplicates,
                            "failed": total_failed,
                            "skipped_records": total_skipped,
                            "sample_inserted": sample_inserted,
                            "sample_updated": sample_updated,
                            "sample_duplicates": sample_duplicates,
                            "sample_failed": sample_failed,
                        },
                        "sync": {
                            "company": config.company_name or "N/A",
                            "report": report_name,
                            "start_time": sync_start_time,
                            "completion_time": sync_end_time,
                            "previous_alter_id": prev_alter_id,
                            "current_alter_id": max_alter_id,
                            "status": "SUCCESS",
                        },
                    }
                    log_entry.message = _json.dumps(audit_payload)
                else:
                    log_entry.message = (
                        f"Sync completed successfully. No new changes.\n"
                        f"Company: {config.company_name or 'N/A'} | Report: {report_name} | LAST_ALTER_ID: {prev_alter_id}"
                    )
                log_entry.records_fetched = total_records
                log_entry.start_alter_id = prev_alter_id
                log_entry.end_alter_id = max_alter_id
                log_entry.end_time = _dt.datetime.now()
                log_entry.timestamp = func.now()
                if total_records > 0:
                    final_log = SyncLog(
                        connection_name=log_entry.connection_name,
                        status="SUCCESS",
                        message=log_entry.message,
                        records_fetched=log_entry.records_fetched,
                        start_alter_id=log_entry.start_alter_id,
                        end_alter_id=log_entry.end_alter_id,
                        start_time=log_entry.start_time,
                        end_time=log_entry.end_time,
                        timestamp=log_entry.timestamp,
                    )
                    self.db.add(final_log)
                    self.db.delete(log_entry)
                self.db.commit()
            
            logger.info(f"Sync completed successfully. {total_records} records fetched and saved.")
            
        except Exception as e:
            logger.error(f"Sync failed: {e}")
            # Convert raw SQLAlchemy/pyodbc dumps into a clear, human-readable message
            raw_err = str(e)
            low_err = raw_err.lower()
            if "insufficient memory available in the buffer pool" in low_err or "(802)" in low_err:
                friendly_err = "SQL Server memory (Buffer Pool) is full. Please free server memory or increase max server memory, then retry."
            elif "general network error" in low_err or "connectionread" in low_err or "10054" in low_err or "communication link failure" in low_err:
                friendly_err = "SQL Server network connection lost during sync. Please check your network/server connection and retry."
            elif "timed out" in low_err or "timeout" in low_err:
                friendly_err = "Connection timed out while communicating with Tally Prime or the database."
            elif "connection refused" in low_err or "failed to establish a new connection" in low_err:
                friendly_err = "Could not connect to Tally Prime. Please ensure Tally Prime is open and the company is loaded."
            else:
                friendly_err = raw_err.split("\n[SQL:")[0].strip()
            # Log failure with full audit details
            log_entry = self.db.query(SyncLog).filter(SyncLog.id == log_id).first()
            if log_entry:
                import json as _json
                import datetime as _dt
                sync_end_time = _dt.datetime.now().strftime("%Y-%m-%d %I:%M:%S %p")
                xml_stats = getattr(self.tally_service, "last_xml_stats", {}) or {}
                err_audit = {
                    "audit_version": 2,
                    "xml": {
                        "total_xml_records": xml_stats.get("total_xml_records", total_records),
                        "fetched": xml_stats.get("fetched", total_records),
                        "valid_records": xml_stats.get("valid_records", total_records),
                        "invalid_records": xml_stats.get("invalid_records", 0),
                        "empty_named_fields": xml_stats.get("empty_named_fields", 0),
                        "malformed_pairs_removed": xml_stats.get("malformed_pairs_removed", 0),
                        "malformed_tokens_removed": xml_stats.get("malformed_tokens_removed", 0),
                        "parent_record_name": xml_stats.get("parent_record_name", ""),
                        "sample_records": xml_stats.get("sample_records", []),
                        "sample_invalid_records": xml_stats.get("sample_invalid_records", []),
                        "malformed_examples": xml_stats.get("malformed_examples", []),
                        "field_audit": xml_stats.get("field_audit", {}),
                    },
                    "db": {
                        "table_name": table_name_used or "N/A",
                        "columns_count": columns_count_used,
                        "inserted": total_inserted,
                        "updated": total_updated,
                        "duplicates": total_duplicates,
                        "failed": total_failed + 1,
                        "skipped_records": total_skipped,
                        "sample_inserted": sample_inserted,
                        "sample_updated": sample_updated,
                        "sample_duplicates": sample_duplicates,
                        "sample_failed": sample_failed,
                    },
                    "sync": {
                        "company": config.company_name if 'config' in locals() and config else "N/A",
                        "report": report_name if 'report_name' in locals() else "N/A",
                        "start_time": sync_start_time if 'sync_start_time' in locals() else "",
                        "completion_time": sync_end_time,
                        "previous_alter_id": prev_alter_id if 'prev_alter_id' in locals() else 0,
                        "current_alter_id": max_alter_id if 'max_alter_id' in locals() else 0,
                        "status": "ERROR",
                        "error": friendly_err,
                    },
                }
                log_entry.status = "ERROR"
                log_entry.start_alter_id = prev_alter_id if 'prev_alter_id' in locals() else 0
                log_entry.end_alter_id = max_alter_id if 'max_alter_id' in locals() else 0
                log_entry.end_time = _dt.datetime.now()
                log_entry.message = _json.dumps(err_audit)
                self.db.commit()
        finally:
            if connection_name:
                LIVE_SYNC_STATE.pop(connection_name, None)
            if log_id:
                LIVE_PROGRESS_STATE.pop(log_id, None)
            if local_db:
                local_db.close()
