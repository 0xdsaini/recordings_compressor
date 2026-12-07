from __future__ import annotations

import socket
from typing import Callable

from textual import on, work
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Vertical, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import Button, Footer, Header, Input, Label, Static

from compressor.config import AppConfig, save_config
from compressor.job_meta import JobMeta, list_jobs_on_disk


def local_url(cfg: AppConfig) -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
    except OSError:
        ip = "127.0.0.1"
    return f"http://{ip}:{cfg.port}"


class ConfirmScreen(ModalScreen[bool]):
    def __init__(self, message: str, confirm_text: str = "YES") -> None:
        super().__init__()
        self._message = message
        self._confirm = confirm_text

    def compose(self) -> ComposeResult:
        yield Vertical(
            Label(self._message),
            Input(placeholder=f'Type "{self._confirm}" to confirm'),
            Button("Confirm", variant="error", id="ok"),
            Button("Cancel", id="cancel"),
        )

    @on(Button.Pressed, "#cancel")
    def cancel(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#ok")
    def ok(self) -> None:
        inp = self.query_one(Input).value.strip()
        if inp == self._confirm:
            self.dismiss(True)


class SettingsScreen(ModalScreen[None]):
    def __init__(self, cfg: AppConfig) -> None:
        super().__init__()
        self._cfg = cfg

    def compose(self) -> ComposeResult:
        c = self._cfg
        yield Vertical(
            Label("Edit data/config.toml — restart app to apply port/host"),
            Label("port"),
            Input(value=str(c.port), id="port"),
            Label("host"),
            Input(value=c.host, id="host"),
            Label("max_file_gb"),
            Input(value=str(c.max_file_gb), id="max_file_gb"),
            Label("min_free_disk_gb"),
            Input(value=str(c.min_free_disk_gb), id="min_free_disk_gb"),
            Label("job_retention_days"),
            Input(value=str(c.job_retention_days), id="job_retention_days"),
            Label("log_retention_days"),
            Input(value=str(c.log_retention_days), id="log_retention_days"),
            Label(f"paused (currently {c.paused})"),
            Button("Toggle paused", id="pause"),
            Button("Save", id="save"),
            Button("Close", id="close"),
        )

    @on(Button.Pressed, "#close")
    def close(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed, "#pause")
    def toggle(self) -> None:
        self._cfg.paused = not self._cfg.paused
        save_config(self._cfg)
        self.app.notify(f"Paused = {self._cfg.paused}")

    @on(Button.Pressed, "#save")
    def save(self) -> None:
        try:
            self._cfg.port = int(self.query_one("#port", Input).value)
            self._cfg.host = self.query_one("#host", Input).value.strip() or "0.0.0.0"
            self._cfg.max_file_gb = float(self.query_one("#max_file_gb", Input).value)
            self._cfg.min_free_disk_gb = float(self.query_one("#min_free_disk_gb", Input).value)
            self._cfg.job_retention_days = int(self.query_one("#job_retention_days", Input).value)
            self._cfg.log_retention_days = int(self.query_one("#log_retention_days", Input).value)
        except ValueError:
            self.app.notify("Invalid number in settings", severity="error")
            return
        save_config(self._cfg)
        self.app.notify("Settings saved")


class CompressorApp(App[None]):
    TITLE = "Recordings Compressor"
    BINDINGS = [
        Binding("q", "quit_normal", "Quit (wipe jobs)"),
        Binding("Q", "quit_nuclear", "Nuclear wipe"),
        Binding("s", "settings", "Settings"),
        Binding("r", "refresh", "Refresh"),
        Binding("c", "cleanup_now", "Cleanup now"),
    ]

    CSS = """
    Screen { background: #0f1419; }
    #status { padding: 1; }
    """

    def __init__(
        self,
        job_manager,
        get_config: Callable[[], AppConfig],
        stop_server: Callable[[], None],
    ) -> None:
        super().__init__()
        self.jm = job_manager
        self.get_config = get_config
        self.stop_server = stop_server

    def compose(self) -> ComposeResult:
        # Default Textual icon (U+2B58) often shows as a tofu codepoint box in Linux terminals.
        yield Header(icon=">")
        yield VerticalScroll(Static(id="status", markup=True), id="scroll")
        yield Footer()

    def on_mount(self) -> None:
        self.set_interval(1, self.refresh_view)

    def refresh_view(self) -> None:
        cfg = self.get_config()
        free, total = self.jm.disk_usage()
        stats = self.jm.get_stats()
        jobs = list_jobs_on_disk()
        lines = [
            f"[bold]Web[/] {local_url(cfg)}",
            f"[bold]Disk[/] {free:.1f} GB free / {total:.1f} GB total",
            f"Paused: {cfg.paused}  |  Processed: {stats['processed']}  Failed: {stats['failed']}",
        ]
        if stats.get("pipeline_frozen"):
            n = len(stats.get("parked_job_ids") or [])
            lines.append(f"[yellow]Pipeline paused[/] ({n}/2 in memory)")
        cur = stats["current_job_id"]
        if cur:
            m = JobMeta.load(cur)
            if m:
                st = m.status
                if m.waiting_external_ffmpeg:
                    st = "waiting for external ffmpeg"
                lines.append(
                    f"[bold cyan]Encoding[/] {m.original_name} @ {m.encode_percent:.1f}% "
                    f"(attempt {m.attempt}) — {st}"
                )
        else:
            shown_paused = False
            for jid in stats.get("parked_job_ids") or []:
                m = JobMeta.load(jid)
                if m:
                    shown_paused = True
                    lines.append(
                        f"[bold cyan]Paused[/] {m.original_name} @ {m.encode_percent:.1f}% "
                        f"(attempt {m.attempt})"
                    )
            if not shown_paused:
                lines.append("[green]Encoder idle[/]")
        q = stats["queue"]
        if q:
            lines.append(f"[yellow]Queue ({len(q)})[/]")
            for jid in q:
                m = JobMeta.load(jid)
                if m:
                    gb = m.input_path().stat().st_size / (1024**3) if m.input_path().exists() else 0
                    lines.append(f"  · {m.original_name} ({gb:.2f} GB)")
        lines.append("")
        lines.append(f"[bold]Jobs on disk[/] ({len(jobs)})")
        for m in jobs[:20]:
            gb = 0.0
            if m.input_path().exists():
                gb = m.input_path().stat().st_size / (1024**3)
            lines.append(f"  {m.status:22} {m.original_name[:40]:40} {gb:.2f} GB")
            if m.error:
                lines.append(f"    [red]{m.error[:120]}[/]")
        lines.append("")
        lines.append("[dim]q=quit+wipe jobs | Q=nuclear+logs | s=settings | c=cleanup now | r=refresh[/]")
        self.query_one("#status", Static).update("\n".join(lines))

    def action_refresh(self) -> None:
        self.refresh_view()

    def action_cleanup_now(self) -> None:
        from compressor.cleanup import expire_global_logs, expire_jobs

        cfg = self.get_config()
        n = len(expire_jobs(cfg.job_retention_days))
        lg = expire_global_logs(cfg.log_retention_days)
        self.notify(f"Cleanup: {n} jobs, {lg} log files")

    def action_settings(self) -> None:
        self.push_screen(SettingsScreen(self.get_config()))

    @work
    async def action_quit_normal(self) -> None:
        ok = await self.push_screen_wait(
            ConfirmScreen(
                "Quit: kill ffmpeg and DELETE ALL job folders?\nConfig and app code are kept.",
                "QUIT",
            )
        )
        if not ok:
            return
        self.jm.stop_worker()
        self.jm.quit_delete_all_jobs()
        self.stop_server()
        self.exit()

    @work
    async def action_quit_nuclear(self) -> None:
        ok = await self.push_screen_wait(
            ConfirmScreen(
                "NUCLEAR: delete ALL jobs, inputs, outputs, AND global logs?\n"
                "config.toml and browser UI are KEPT.",
                "DELETE ALL",
            )
        )
        if not ok:
            return
        self.jm.stop_worker()
        self.jm.nuclear_wipe()
        self.stop_server()
        self.exit()


def run_tui(job_manager, get_config, stop_server) -> None:
    CompressorApp(job_manager, get_config, stop_server).run()