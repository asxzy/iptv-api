import configparser
import logging
import os
import re
import shutil
import socket
import sys


def resource_path(relative_path, persistent=False):
    """
    Get the resource path
    """
    base_path = os.path.abspath(".")
    total_path = os.path.join(base_path, relative_path)
    if persistent or os.path.exists(total_path):
        return total_path
    else:
        try:
            base_path = sys._MEIPASS
            return os.path.join(base_path, relative_path)
        except Exception:
            return total_path


def get_resolution_value(resolution_str):
    """
    Get resolution value from string
    """
    pattern = r"(\d+)[xX*](\d+)"
    match = re.search(pattern, resolution_str)
    if match:
        width, height = map(int, match.groups())
        return width * height
    else:
        return 0


def _scan_float(parser, key, fallback):
    """Read a float from [Settings], falling back on any parse/lookup error."""
    try:
        value = parser.getfloat("Settings", key, fallback=fallback)
    except (TypeError, ValueError, configparser.Error):
        return float(fallback)
    if value is None:
        return float(fallback)
    return float(value)


def _scan_positive_float(parser, key, fallback):
    value = _scan_float(parser, key, fallback)
    return value if value > 0 else float(fallback)


def _scan_non_negative_float(parser, key, fallback):
    value = _scan_float(parser, key, fallback)
    return value if value >= 0 else 0.0


def _scan_int(parser, key, fallback):
    """Read an int from [Settings], falling back on any parse/lookup error."""
    try:
        value = parser.getint("Settings", key, fallback=fallback)
    except (TypeError, ValueError, configparser.Error):
        return int(fallback)
    if value is None:
        return int(fallback)
    return int(value)


class ConfigManager:

    def __init__(self):
        self.config = None
        self.load()
        self.override_config_with_env()

    def __getattr__(self, name, *args, **kwargs):
        return getattr(self.config, name, *args, **kwargs)

    @property
    def open_service(self):
        return self.config.getboolean("Settings", "open_service", fallback=True)

    @property
    def open_update(self):
        return self.config.getboolean("Settings", "open_update", fallback=True)

    @property
    def open_use_cache(self):
        return self.config.getboolean("Settings", "open_use_cache", fallback=True)

    @property
    def open_request(self):
        return self.config.getboolean("Settings", "open_request", fallback=False)

    @property
    def open_filter_speed(self):
        return self.config.getboolean(
            "Settings", "open_filter_speed", fallback=True
        )

    @property
    def open_filter_resolution(self):
        return self.config.getboolean(
            "Settings", "open_filter_resolution", fallback=True
        )

    @property
    def open_filter_ad(self):
        return self.config.getboolean(
            "Settings", "open_filter_ad", fallback=True
        )

    @property
    def ipv_type(self):
        return self.config.get("Settings", "ipv_type", fallback="all").lower()

    @property
    def open_ipv6(self):
        return (
                "ipv6" in self.ipv_type or "all" in self.ipv_type
        )

    @property
    def ipv_type_prefer(self):
        return [
            ipv_type_value.lower()
            for ipv_type in self.config.get(
                "Settings", "ipv_type_prefer", fallback=""
            ).split(",")
            if (ipv_type_value := ipv_type.strip())
        ]

    @property
    def ipv6_support(self):
        return self.config.getboolean("Settings", "ipv6_support", fallback=False)

    @property
    def origin_type_prefer(self):
        return [
            origin_value.lower()
            for origin in self.config.get(
                "Settings",
                "origin_type_prefer",
                fallback="",
            ).split(",")
            if (origin_value := origin.strip())
        ]

    @property
    def subscribe_num(self):
        return self.config.getint("Settings", "subscribe_num", fallback=10)

    @property
    def source_limits(self):
        return {
            "all": self.urls_limit,
            "local": self.local_num,
            "subscribe": self.subscribe_num,
        }

    @property
    def min_speed(self):
        return self.config.getfloat("Settings", "min_speed", fallback=0.5)

    @property
    def min_resolution(self):
        return self.config.get("Settings", "min_resolution", fallback="1920x1080")

    @property
    def min_resolution_value(self):
        return get_resolution_value(self.min_resolution)

    @property
    def max_resolution(self):
        return self.config.get("Settings", "max_resolution", fallback="1920x1080")

    @property
    def max_resolution_value(self):
        return get_resolution_value(self.max_resolution)

    @property
    def urls_limit(self):
        return self.config.getint("Settings", "urls_limit", fallback=10)

    @property
    def open_url_info(self):
        return self.config.getboolean("Settings", "open_url_info", fallback=True)

    @property
    def source_file(self):
        return self.config.get("Settings", "source_file", fallback="config/demo.txt")

    @property
    def final_file(self):
        return self.config.get("Settings", "final_file", fallback="output/result.txt")

    @property
    def open_m3u_result(self):
        return self.config.getboolean("Settings", "open_m3u_result", fallback=True)

    @property
    def open_subscribe(self):
        return self.config.getboolean("Settings", f"open_subscribe", fallback=True)

    @property
    def open_method(self):
        return {
            "epg": self.open_epg,
            "local": self.open_local,
            "subscribe": self.open_subscribe,
        }

    @property
    def open_history(self):
        return self.config.getboolean("Settings", "open_history", fallback=True)

    @property
    def open_speed_test(self):
        return self.config.getboolean("Settings", "open_speed_test", fallback=True)

    @property
    def open_update_time(self):
        return self.config.getboolean("Settings", "open_update_time", fallback=True)

    @property
    def request_timeout(self):
        return self.config.getint("Settings", "request_timeout", fallback=10)

    @property
    def speed_test_timeout(self):
        return self.config.getint("Settings", "speed_test_timeout", fallback=10)

    @property
    def open_empty_category(self):
        return self.config.getboolean("Settings", "open_empty_category", fallback=True)

    @property
    def app_port(self):
        return self.config.getint("Settings", "app_port", fallback=5180)

    @property
    def nginx_http_port(self):
        return self.config.getint("Settings", "nginx_http_port", fallback=8080)

    @property
    def nginx_rtmp_port(self):
        return self.config.getint("Settings", "nginx_rtmp_port", fallback=1935)

    @property
    def open_supply(self):
        return self.config.getboolean("Settings", "open_supply", fallback=False)

    @property
    def sort_by(self):
        raw = self.config.get("Settings", "sort_by", fallback="speed")
        allowed = ("speed", "delay", "resolution")
        result = [s.strip().lower() for s in str(raw).split(",") if s.strip().lower() in allowed]
        return result or ["speed"]

    @property
    def update_time_position(self):
        return self.config.get("Settings", "update_time_position", fallback="top")

    @property
    def time_zone(self):
        return self.config.get("Settings", "time_zone", fallback="Asia/Shanghai")

    @property
    def open_local(self):
        return self.config.getboolean("Settings", "open_local", fallback=True)

    @property
    def local_num(self):
        return self.config.getint("Settings", "local_num", fallback=10)

    @property
    def speed_test_filter_host(self):
        return self.config.getboolean("Settings", "speed_test_filter_host", fallback=False)

    @property
    def cdn_urls(self):
        raw = self.config.get("Settings", "cdn_url", fallback="")
        return [u.strip() for u in re.split(r"[,\n]", raw) if u.strip()]

    @property
    def cdn_url(self):
        urls = self.cdn_urls
        return urls[0] if urls else ""

    @property
    def open_rtmp(self):
        return not os.getenv("GITHUB_ACTIONS") and self.config.getboolean("Settings", "open_rtmp", fallback=True)

    @property
    def open_headers(self):
        return self.config.getboolean("Settings", "open_headers", fallback=True)

    @property
    def user_agent(self):
        return self.config.get("Settings", "user_agent", fallback="").strip()

    @property
    def log_level(self):
        level = self.config.get("Settings", "log_level", fallback="INFO").upper()
        return getattr(logging, level, logging.INFO)

    @property
    def open_epg(self):
        return self.config.getboolean("Settings", "open_epg", fallback=True)

    @property
    def open_subscribe_epg(self):
        return self.config.getboolean("Settings", "open_subscribe_epg", fallback=True)

    @property
    def speed_test_limit(self):
        return self.config.getint("Settings", "speed_test_limit", fallback=5)

    @property
    def ffmpeg_concurrency(self):
        """Process-wide cap on concurrent ffmpeg/ffprobe subprocesses (bounds native memory)."""
        return self.config.getint("Settings", "ffmpeg_concurrency", fallback=3)

    @property
    def location(self):
        return [
            l.strip()
            for l in self.config.get(
                "Settings", "location", fallback=""
            ).split(",")
            if l.strip()
        ]

    @property
    def isp(self):
        return [
            i.strip()
            for i in self.config.get(
                "Settings", "isp", fallback=""
            ).split(",")
            if i.strip()
        ]

    @property
    def update_mode(self):
        return self.config.get("Settings", "update_mode", fallback="interval")

    @property
    def update_interval(self):
        raw = self.config.get("Settings", "update_interval", fallback="12")
        if raw is None or str(raw).strip() == "":
            return None
        try:
            return float(raw)
        except (ValueError, TypeError):
            return 12.0

    @property
    def update_times(self):
        return self.config.get("Settings", "update_times", fallback="")

    @property
    def update_startup(self):
        return self.config.getboolean("Settings", "update_startup", fallback=True)

    @property
    def logo_url(self):
        return self.config.get("Settings", "logo_url", fallback="")

    @property
    def logo_type(self):
        return self.config.get("Settings", "logo_type", fallback="png")

    @property
    def open_subscribe_logo(self):
        return self.config.getboolean("Settings", "open_subscribe_logo", fallback=True)

    @property
    def rtmp_idle_timeout(self):
        return self.config.getint("Settings", "rtmp_idle_timeout", fallback=300)

    @property
    def rtmp_max_streams(self):
        return self.config.getint("Settings", "rtmp_max_streams", fallback=10)

    @property
    def rtmp_transcode_mode(self):
        return (self.config.get("Settings", "rtmp_transcode_mode", fallback="copy") or "copy").lower()

    @property
    def public_scheme(self):
        return self.config.get("Settings", "public_scheme", fallback="http") or "http"

    @property
    def public_domain(self):
        cfg = self.config.get("Settings", "public_domain", fallback="127.0.0.1")
        if cfg and cfg != "127.0.0.1":
            return cfg
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            try:
                s.connect(("8.8.8.8", 80))
                ip = s.getsockname()[0]
            finally:
                s.close()
            if ip and not ip.startswith("127."):
                return ip
        except Exception:
            pass
        return cfg

    @property
    def public_port(self):
        env = os.getenv("PUBLIC_PORT")
        if env:
            try:
                return int(env)
            except ValueError:
                return env
        return self.nginx_http_port if self.open_rtmp else self.app_port

    @property
    def language(self):
        return self.config.get("Settings", "language", fallback="zh_CN")

    @property
    def http_proxy(self):
        return self.config.get("Settings", "http_proxy", fallback="").strip()

    @property
    def open_realtime_write(self):
        return self.config.getboolean("Settings", "open_realtime_write", fallback=True)

    @property
    def open_full_speed_test(self):
        return self.config.getboolean("Settings", "open_full_speed_test", fallback=False)

    @property
    def resolution_speed_map(self):
        mapping = {}
        for item in self.config.get("Settings", "resolution_speed_map", fallback="").split(","):
            if ":" in item:
                resolution_part, speed_part = item.split(":", 1)
                resolution = resolution_part.strip()
                try:
                    speed = float(speed_part.strip())
                    mapping[resolution] = speed
                except ValueError:
                    pass
        return mapping

    @property
    def ranking_weights(self):
        getf = self.config.getfloat
        return {
            "w_quality": getf("Settings", "ranking_w_quality", fallback=0.5),
            "w_loadability": getf("Settings", "ranking_w_loadability", fallback=0.5),
            "w_res": getf("Settings", "ranking_w_res", fallback=0.5),
            "w_enc": getf("Settings", "ranking_w_enc", fallback=0.35),
            "w_fps": getf("Settings", "ranking_w_fps", fallback=0.15),
            "w_start": getf("Settings", "ranking_w_start", fallback=0.3),
            "w_margin": getf("Settings", "ranking_w_margin", fallback=0.7),
            "delay_max": getf("Settings", "ranking_delay_max", fallback=3000.0),
            "margin_target": getf("Settings", "ranking_margin_target", fallback=2.0),
            "target_bpp": getf("Settings", "ranking_target_bpp", fallback=0.1),
            "ref_throughput_mbps": getf("Settings", "ranking_ref_throughput_mbps", fallback=10.0),
            "bpp_prior_floor": getf("Settings", "ranking_bpp_prior_floor", fallback=0.7),
            "bpp_prior_knee": getf("Settings", "ranking_bpp_prior_knee", fallback=0.3),
        }

    @property
    def open_full_probe(self):
        return self.config.getboolean("Settings", "open_full_probe", fallback=False)

    @property
    def authenticity_config(self):
        getf = self.config.getfloat
        return {
            "ssim_low": getf("Settings", "ssim_low", fallback=0.96),
            "ssim_high": getf("Settings", "ssim_high", fallback=0.985),
        }

    @property
    def open_deep_probe(self):
        return self.config.getboolean("Settings", "open_deep_probe", fallback=True)

    @property
    def deep_probe_top_n(self):
        return self.config.getint("Settings", "deep_probe_top_n", fallback=5)

    @property
    def deep_probe_sample_seconds(self):
        return self.config.getint("Settings", "deep_probe_sample_seconds", fallback=4)

    @property
    def deep_probe_sample_frames(self):
        """Frame budget for the deep probe (replaces the old seconds budget).

        Sampling is bounded by decoded frame count, not stream duration: `-t`
        forces a live feed to block for the whole budget, and the authenticity
        signals saturate long before it (measured identical keep-ratio at 5 vs
        100 frames, SSIM drift < 0.0003).
        """
        return self.config.getint("Settings", "deep_probe_sample_frames", fallback=25)

    @property
    def deep_probe_timeout(self):
        return self.config.getint("Settings", "deep_probe_timeout", fallback=15)

    @property
    def open_unmatch_category(self):
        return self.config.getboolean("Settings", "open_unmatch_category", fallback=False)

    @property
    def open_auto_disable_source(self):
        return self.config.getboolean("Settings", "open_auto_disable_source", fallback=False)

    @property
    def open_proxy(self):
        return self.config.getboolean("Settings", "open_proxy", fallback=True)

    @property
    def proxy_timeout(self):
        """
        Seconds allowed for one upstream playlist fetch in /proxy.

        A playlist is a small text file, but an overseas origin can take ~20s to
        answer (measured max 19.92s on a working station) while a dead one never
        answers at all. The bound must clear the slow-but-alive tail, so it is
        generous; a dead upstream holding its thread for this long no longer
        stalls the rest of the service because gunicorn serves on multiple
        threads (see entrypoint.sh). Non-positive or unparseable values fall
        back to the default rather than disabling the bound, so a typo cannot
        reintroduce an unbounded wait.
        """
        try:
            value = self.config.getfloat("Settings", "proxy_timeout", fallback=30.0)
        except (TypeError, ValueError):
            return 30.0
        return value if value > 0 else 30.0

    # ------------------------------------------------------------------
    # Scanner / scheduler knobs
    # ------------------------------------------------------------------
    # All scanner settings are read from the [Settings] section so they work
    # with the normal environment override path.  Every property is total:
    # a missing, blank or malformed value falls back to the documented
    # default and never raises, because a config typo must not break a scan.

    @property
    def open_scan_persist(self):
        """Persist scan state between runs (durable lease/TTL scheduling)."""
        try:
            return self.config.getboolean(
                "Settings", "open_scan_persist", fallback=True
            )
        except (TypeError, ValueError, configparser.Error):
            return True

    @property
    def scan_state_db_path(self):
        """SQLite path for durable scanner state."""
        try:
            value = self.config.get(
                "Settings", "scan_state_db_path", fallback=""
            )
        except (TypeError, configparser.Error):
            value = ""
        value = (value or "").strip()
        return value or "output/data/scan_state.db"

    @property
    def scan_lease_seconds(self):
        """How long a worker lease on a scan item stays valid."""
        return _scan_positive_float(self.config, "scan_lease_seconds", 60.0)

    @property
    def scan_heartbeat_seconds(self):
        """Lease heartbeat interval; never longer than the lease itself."""
        heartbeat = _scan_positive_float(
            self.config, "scan_heartbeat_seconds", 15.0
        )
        lease = self.scan_lease_seconds
        return heartbeat if heartbeat <= lease else lease

    @property
    def scan_ttl_seconds(self):
        """Skip probes whose last success is younger than this; 0 disables TTL."""
        return _scan_non_negative_float(self.config, "scan_ttl_seconds", 0.0)

    @property
    def scan_stale_grace_seconds(self):
        """How long stale-but-known-good results may still be served."""
        return _scan_non_negative_float(
            self.config, "scan_stale_grace_seconds", 86400.0
        )

    @property
    def scan_backoff_base(self):
        """Base delay for exponential retry backoff, in seconds."""
        return _scan_positive_float(self.config, "scan_backoff_base", 60.0)

    @property
    def scan_backoff_max(self):
        """Upper bound for retry backoff; never below the base."""
        maximum = _scan_positive_float(
            self.config, "scan_backoff_max", 86400.0
        )
        return max(maximum, self.scan_backoff_base)

    @property
    def scan_host_promote_after(self):
        """Failed URLs on one host before escalating health to host scope."""
        return max(
            1, _scan_int(self.config, "scan_host_promote_after", 2)
        )

    @property
    def scan_ip_promote_after(self):
        """Failed hosts on one IP before escalating health to IP scope."""
        return max(1, _scan_int(self.config, "scan_ip_promote_after", 3))

    @property
    def scan_half_open_limit(self):
        """Concurrent trial probes allowed while a circuit is half-open."""
        return max(1, _scan_int(self.config, "scan_half_open_limit", 1))

    @property
    def scan_source_quarantine_seconds(self):
        """How long a failing subscribe source is quarantined; 0 disables."""
        return _scan_non_negative_float(
            self.config, "scan_source_quarantine_seconds", 1800.0
        )

    @property
    def scan_exploration_quota(self):
        """Fraction of each scan budget reserved for unproven URLs (0..1)."""
        quota = _scan_float(self.config, "scan_exploration_quota", 0.1)
        return min(1.0, max(0.0, quota))

    @property
    def scan_source_snapshot_ttl_seconds(self):
        """Reuse a fetched subscribe-source snapshot within this window."""
        return _scan_non_negative_float(
            self.config, "scan_source_snapshot_ttl_seconds", 1800.0
        )

    def load(self):
        """
        Load the config
        """
        self.config = configparser.ConfigParser()
        user_config_path = resource_path("config/user_config.ini")
        default_config_path = resource_path("config/config.ini")

        # user config overwrites default config
        config_files = [default_config_path, user_config_path]
        for config_file in config_files:
            if os.path.exists(config_file):
                with open(config_file, "r", encoding="utf-8") as f:
                    self.config.read_file(f)

    def override_config_with_env(self):
        for section in self.config.sections():
            for key in self.config[section]:
                section_key = f"{section}_{key}"
                candidates = (key, key.upper(), section_key, section_key.upper())
                for env_name in candidates:
                    env_val = os.getenv(env_name)
                    if env_val is not None:
                        self.config.set(section, key, env_val)
                        break

    def set(self, section, key, value):
        """
        Set the config
        """
        self.config.set(section, key, value)

    def save(self):
        """
        Save config with write
        """
        user_config_file = "config/" + (
            "user_config.ini"
            if os.path.exists(resource_path("user_config.ini"))
            else "config.ini"
        )
        user_config_path = resource_path(user_config_file, persistent=True)
        if not os.path.exists(user_config_path):
            os.makedirs(os.path.dirname(user_config_path), exist_ok=True)
        with open(user_config_path, "w", encoding="utf-8") as configfile:
            self.config.write(configfile)

    def copy(self, path="config"):
        """
        Copy config files to current directory
        """
        dest_folder = os.path.join(os.getcwd(), path)
        try:
            src_dir = resource_path(path)
            if os.path.exists(src_dir):
                if not os.path.exists(dest_folder):
                    os.makedirs(dest_folder, exist_ok=True)

                for root, _, files in os.walk(src_dir):
                    for file in files:
                        src_file_path = os.path.join(root, file)
                        relative_path = os.path.relpath(src_file_path, src_dir)
                        dest_file_path = os.path.join(dest_folder, relative_path)

                        dest_file_dir = os.path.dirname(dest_file_path)
                        if not os.path.exists(dest_file_dir):
                            os.makedirs(dest_file_dir, exist_ok=True)

                        if not os.path.exists(dest_file_path):
                            shutil.copy(src_file_path, dest_file_path)
        except Exception as e:
            logging.getLogger(__name__).error("Failed to copy files: %s", e)


config = ConfigManager()
