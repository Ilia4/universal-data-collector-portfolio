from __future__ import annotations

import csv
import json
import math
import os
import re
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from openpyxl import Workbook
from openpyxl.comments import Comment
from openpyxl.styles import Font, PatternFill, Alignment
from openpyxl.utils import get_column_letter

from app import storage


DEFAULT_MAX_EXPORT_RECORDS = 10_000
DEFAULT_MAX_EXPORT_COLUMNS = 512
DEFAULT_MAX_EXPORT_CELLS = 500_000
EXCEL_CELL_LIMIT = 32_767
FORMULA_PREFIXES = ("=", "+", "-", "@")
FORMULA_LEADING_WHITESPACE = " \t\r\n"

METADATA_COLUMNS = (
    "record.id",
    "record.research_id",
    "record.type",
    "record.source_url",
    "record.review_status",
    "record.created_at",
)


class ExportError(RuntimeError):
    """Base error for record exports."""


class NoRecordsError(ExportError):
    """The research exists but has no saved records."""


class ExportLimitError(ExportError):
    """The requested export exceeds a configured safety limit."""


class ExportDataError(ExportError):
    """Stored record data cannot be exported without losing information."""


@dataclass(frozen=True)
class ExportResult:
    path: Path
    record_count: int
    column_count: int
    columns: tuple[str, ...]


@dataclass(frozen=True)
class ExportDataset:
    research_id: str
    record_count: int
    column_count: int
    columns: tuple[str, ...]
    field_names: tuple[str, ...]

    def iter_rows(self) -> Iterator[list]:
        return _iter_export_rows(self.research_id, self.field_names)


def _positive_env_limit(name: str, default: int) -> int:
    raw_value = os.getenv(name)

    if raw_value is None:
        return default

    try:
        value = int(raw_value)
    except ValueError as error:
        raise ExportLimitError(f"{name} должен быть целым числом") from error

    if value < 1:
        raise ExportLimitError(f"{name} должен быть больше нуля")

    return value


def _load_export_schema(
    research_id: str,
    *,
    max_records: int,
    max_columns: int,
    max_cells: int,
) -> tuple[int, list[str]]:
    storage.init_db()

    with closing(sqlite3.connect(storage.DB_PATH)) as connection:
        count = connection.execute(
            """
            SELECT COUNT(*)
            FROM extracted_records
            WHERE research_id = ?
            """,
            (research_id,),
        ).fetchone()[0]

        if count == 0:
            raise NoRecordsError("В исследовании нет сохранённых записей")

        if count > max_records:
            raise ExportLimitError(
                f"Экспорт содержит {count} записей при лимите {max_records}"
            )

        field_names: list[str] = []
        seen_fields: set[str] = set()

        rows = connection.execute(
            """
            SELECT data_json
            FROM extracted_records
            WHERE research_id = ?
            ORDER BY rowid
            """,
            (research_id,),
        )

        for (data_json,) in rows:
            data = _parse_record_data(data_json)

            for field_name in data:
                if field_name not in seen_fields:
                    seen_fields.add(field_name)
                    field_names.append(field_name)

                    total_columns = len(METADATA_COLUMNS) + len(field_names)
                    if total_columns > max_columns:
                        raise ExportLimitError(
                            "Экспорт содержит слишком много столбцов: "
                            f"{total_columns} при лимите {max_columns}"
                        )

        total_cells = count * (len(METADATA_COLUMNS) + len(field_names))

        if total_cells > max_cells:
            raise ExportLimitError(
                "Экспорт содержит слишком много ячеек: "
                f"{total_cells} при лимите {max_cells}"
            )

    return count, field_names


def _parse_record_data(data_json: str) -> dict:
    try:
        data = json.loads(data_json)
    except (TypeError, json.JSONDecodeError) as error:
        raise ExportDataError("Запись содержит некорректный JSON") from error

    if not isinstance(data, dict):
        raise ExportDataError("Поле data_json должно содержать JSON-объект")

    return data


def _serialize_value(value):
    if value is None:
        return ""

    if isinstance(value, (dict, list)):
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    if isinstance(value, float) and not math.isfinite(value):
        return str(value)

    if isinstance(value, (str, int, float, bool)):
        return value

    return json.dumps(value, ensure_ascii=False, default=str)


def _iter_export_rows(
    research_id: str,
    field_names: Sequence[str],
) -> Iterator[list]:
    with closing(sqlite3.connect(storage.DB_PATH)) as connection:
        connection.row_factory = sqlite3.Row

        rows = connection.execute(
            """
            SELECT
                id,
                research_id,
                record_type,
                source_url,
                review_status,
                created_at,
                data_json
            FROM extracted_records
            WHERE research_id = ?
            ORDER BY rowid
            """,
            (research_id,),
        )

        for row in rows:
            data = _parse_record_data(row["data_json"])
            from app.object_quality import evaluate_object
            quality = evaluate_object(connection, row['id'], data=data)
            yield [
                row["id"],
                row["research_id"],
                row["record_type"],
                row["source_url"],
                quality['review_status'],
                row["created_at"],
                *(_serialize_value(data.get(field_name)) for field_name in field_names),
            ]


def _csv_safe_value(value):
    if not isinstance(value, str):
        return value

    candidate = value.lstrip(FORMULA_LEADING_WHITESPACE)

    if candidate.startswith(FORMULA_PREFIXES):
        return "'" + value

    return value


def _validate_excel_text(value: str) -> None:
    if len(value) > EXCEL_CELL_LIMIT:
        raise ExportDataError(
            "Текстовое значение превышает лимит Excel в 32767 символов"
        )


def export_csv(
    output_path: Path,
    columns: Sequence[str],
    rows: Iterator[list],
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8-sig", newline="") as output_file:
        writer = csv.writer(output_file, lineterminator="\n")
        writer.writerow(columns)

        for row in rows:
            writer.writerow([_csv_safe_value(value) for value in row])


def export_xlsx(
    output_path: Path,
    columns: Sequence[str],
    rows: Iterator[list],
    *, research_id: str | None = None, max_cells: int | None = None,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = "Records"
    worksheet.freeze_panes = "A2"

    header_fill = PatternFill(fill_type="solid", fgColor="1F4E78")
    header_font = Font(color="FFFFFF", bold=True)

    for column_index, column_name in enumerate(columns, start=1):
        _validate_excel_text(column_name)
        cell = worksheet.cell(row=1, column=column_index, value=column_name)
        cell.data_type = "s"
        cell.fill = header_fill
        cell.font = header_font

    widths = [len(column_name) for column_name in columns]
    row_index = 2

    for row in rows:
        for column_index, value in enumerate(row, start=1):
            cell = worksheet.cell(row=row_index, column=column_index)

            if isinstance(value, str):
                _validate_excel_text(value)
                cell.value = value
                cell.data_type = "s"
            else:
                cell.value = value

            widths[column_index - 1] = min(
                60,
                max(widths[column_index - 1], len(str(value))),
            )

        row_index += 1

    last_column = get_column_letter(len(columns))
    worksheet.auto_filter.ref = f"A1:{last_column}{row_index - 1}"

    for column_index, width in enumerate(widths, start=1):
        worksheet.column_dimensions[get_column_letter(column_index)].width = max(
            12,
            min(60, width + 2),
        )

    if research_id:
        _add_presentation(workbook, worksheet, columns, research_id, max_cells=max_cells)

    workbook.save(output_path)


def export_research_records(
    research_id: str,
    export_format: str,
    output_path: str | Path,
    *,
    max_records: int | None = None,
    max_columns: int | None = None,
    max_cells: int | None = None,
) -> ExportResult:
    export_format = export_format.lower().strip()
    if export_format not in {"csv", "xlsx"}:
        raise ValueError("Формат экспорта должен быть csv или xlsx")

    dataset = prepare_export_dataset(
        research_id,
        max_records=max_records,
        max_columns=max_columns,
        max_cells=max_cells,
    )

    path = Path(output_path)
    rows = dataset.iter_rows()

    if export_format == "csv":
        export_csv(path, dataset.columns, rows)
    else:
        export_xlsx(path, dataset.columns, rows, research_id=research_id, max_cells=max_cells)

    return ExportResult(
        path=path,
        record_count=dataset.record_count,
        column_count=dataset.column_count,
        columns=dataset.columns,
    )


def _add_presentation(workbook, technical, columns, research_id, *, max_cells=None):
    from app.export_labels import labels, STATUS_RU, SCOPE_RU
    from app.phone_quality import phone_fields
    with closing(sqlite3.connect(storage.DB_PATH)) as conn:
        conn.row_factory=sqlite3.Row
        limit=max_cells or _positive_env_limit('UDC_EXPORT_MAX_CELLS',DEFAULT_MAX_EXPORT_CELLS)
        records_count=conn.execute('SELECT count(*) FROM extracted_records WHERE research_id=?',(research_id,)).fetchone()[0]
        evidence_count=conn.execute('SELECT count(*) FROM record_fact_evidence WHERE research_id=?',(research_id,)).fetchone()[0]
        evidence_width=len(conn.execute('PRAGMA table_info(record_fact_evidence)').fetchall())
        if records_count*(2*len(columns)+4)+evidence_count*evidence_width>limit:
            raise ExportLimitError('Полный XLSX с исходными данными и доказательствами превышает лимит ячеек')
        task=conn.execute('SELECT task FROM researches WHERE id=?',(research_id,)).fetchone()[0]
        plan={}
        if conn.execute("SELECT 1 FROM sqlite_master WHERE name='research_runners'").fetchone():
            row=conn.execute('SELECT plan_json FROM research_runners WHERE research_id=?',(research_id,)).fetchone()
            if row:plan=json.loads(row[0] or '{}')
        public_columns=[c for c in columns if c.startswith('data.')]+[c for c in columns if c.startswith('record.') and c not in ('record.id','record.research_id')]
        headers,lang=labels(public_columns,task,plan)
        main=workbook.create_sheet('Результаты' if lang=='ru' else 'Results',0)
        mapping=[columns.index(c) for c in public_columns]
        rows=conn.execute('SELECT id,data_json FROM extracted_records WHERE research_id=? ORDER BY rowid',(research_id,)).fetchall()
        has_phones=any(phone_fields(json.loads(r['data_json'])) for r in rows)
        if has_phones:headers.append('Проверка принадлежности телефона' if lang=='ru' else 'Phone ownership verification')
        headers.append('Предупреждения о качестве полей' if lang=='ru' else 'Field quality warnings')
        main.append(headers)
        required_paths=plan.get('required_fields') or []
        if 'record.review_status' in public_columns and required_paths:
            # A status is about the mandatory fields only; say which, so
            # "verified" is not read as "the whole card was checked".
            required_labels,_=labels(required_paths,task,plan)
            note=(f"Статус относится только к обязательным полям: {', '.join(required_labels)}. Остальные поля могут быть не заполнены или не проверены — см. «Предупреждения о качестве полей»."
                  if lang=='ru' else
                  f"The status covers the mandatory fields only: {', '.join(required_labels)}. Other fields may be empty or unchecked — see the field quality warnings.")
            main.cell(1,public_columns.index('record.review_status')+1).comment=Comment(note,'UDC')
        raw=workbook.create_sheet('Raw JSON');raw.append(['record.id','data_json'])
        evidence_sheet=workbook.create_sheet('Evidence')
        cursor=conn.execute('SELECT * FROM record_fact_evidence WHERE research_id=? ORDER BY rowid',(research_id,))
        evidence_columns=[c[0] for c in cursor.description]
        evidence_sheet.append(evidence_columns)
        for evidence in cursor:
            if evidence_sheet.max_row*len(evidence_columns)>DEFAULT_MAX_EXPORT_CELLS:
                raise ExportLimitError('Слишком много доказательств для XLSX')
            evidence_sheet.append([_serialize_value(evidence[c]) for c in evidence_columns])
        for source,technical_row in zip(rows,technical.iter_rows(min_row=2,values_only=True)):
            data=json.loads(source['data_json']);values=[technical_row[i] for i in mapping]
            from app.object_quality import evaluate_object
            quality=evaluate_object(conn,source['id'],data=data)
            checks=list(quality['all_phone_checks'].values())
            for i,path in enumerate(public_columns):
                if path=='record.review_status' and lang=='ru':values[i]=STATUS_RU.get(values[i],values[i])
                if path in ('data.phone_scope','data.contact_scope') and lang=='ru':values[i]=SCOPE_RU.get(values[i],values[i])
            if has_phones:
                if not checks:values.append('' )
                elif all(c['direct'] for c in checks):values.append('Принадлежность подтверждена' if lang=='ru' else 'Ownership confirmed')
                else:
                    reasons=set(reason for check in checks for reason in check['reasons'])
                    hint='Контакт головной организации' if 'headquarters_contact' in reasons else 'Контакт отдельного отдела' if 'department_contact' in reasons else 'Принадлежность не подтверждена'
                    values.append(hint if lang=='ru' else 'Ownership not confirmed')
            warnings={p:q for p,q in quality['field_quality'].items() if q['status']!='source_supported' or q['reasons']}
            values.append(json.dumps(warnings,ensure_ascii=False,sort_keys=True) if warnings else '')
            main.append(values)
            for index,path in enumerate(public_columns,1):
                value=values[index-1]
                if path in ('data.website','data.site','data.domain') and isinstance(value,str) and re.fullmatch(r'(?:[\w-]+\.)+[\w-]{2,}(?:/[^\s]*)?',value):
                    cell=main.cell(main.max_row,index);cell.hyperlink='https://'+value
                    cell.font=Font(name='Arial',size=10,color='0563C1',underline='single')
            raw.append([source['id'],source['data_json']])
        workbook.active=0
        for sheet in (main,technical,raw,evidence_sheet):
            sheet.freeze_panes='A2';sheet.sheet_view.showGridLines=False
            sheet.auto_filter.ref=sheet.dimensions
            sheet.row_dimensions[1].height=42
            for cell in sheet[1]:
                if isinstance(cell.value,str):
                    _validate_excel_text(cell.value);cell.data_type='s'
                cell.fill=PatternFill(fill_type='solid',fgColor='1F4E78')
                cell.font=Font(name='Arial',color='FFFFFF',bold=True,size=10)
                cell.alignment=Alignment(wrap_text=True,vertical='center',horizontal='center')
            for cells in sheet.iter_rows(min_row=2):
                height=24
                for cell in cells:
                    if isinstance(cell.value,str):
                        _validate_excel_text(cell.value);cell.data_type='s'
                        if cell.value.startswith(('http://','https://')) and not re.search(r'\s',cell.value):
                            cell.hyperlink=cell.value;cell.font=Font(name='Arial',size=10,color='0563C1',underline='single')
                    cell.alignment=Alignment(wrap_text=True,vertical='top')
                    height=max(height,min(409,15*(1+len(str(cell.value or ''))//45)))
                sheet.row_dimensions[cells[0].row].height=height
            for i in range(1,sheet.max_column+1):
                max_length=max((len(str(c[0].value or '')) for c in sheet.iter_rows(min_col=i,max_col=i,max_row=min(sheet.max_row,80))),default=15)
                sheet.column_dimensions[get_column_letter(i)].width=min(50,max(20,max_length+2))
        main.sheet_properties.tabColor='1F4E78'


def prepare_export_dataset(
    research_id: str,
    *,
    max_records: int | None = None,
    max_columns: int | None = None,
    max_cells: int | None = None,
) -> ExportDataset:
    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if max_records is None:
        max_records = _positive_env_limit(
            "UDC_EXPORT_MAX_RECORDS",
            DEFAULT_MAX_EXPORT_RECORDS,
        )

    if max_columns is None:
        max_columns = _positive_env_limit(
            "UDC_EXPORT_MAX_COLUMNS",
            DEFAULT_MAX_EXPORT_COLUMNS,
        )

    if max_cells is None:
        max_cells = _positive_env_limit(
            "UDC_EXPORT_MAX_CELLS",
            DEFAULT_MAX_EXPORT_CELLS,
        )

    if (
        max_records < 1
        or max_columns < len(METADATA_COLUMNS)
        or max_cells < len(METADATA_COLUMNS)
    ):
        raise ExportLimitError("Некорректные ограничения экспорта")

    record_count, field_names = _load_export_schema(
        research_id.strip(),
        max_records=max_records,
        max_columns=max_columns,
        max_cells=max_cells,
    )

    columns = (*METADATA_COLUMNS, *(f"data.{name}" for name in field_names))

    return ExportDataset(
        research_id=research_id.strip(),
        record_count=record_count,
        column_count=len(columns),
        columns=columns,
        field_names=tuple(field_names),
    )
