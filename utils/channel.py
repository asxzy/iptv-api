import asyncio
import gzip
import hashlib
import math
import os
import pickle
import re
import tempfile
from collections import defaultdict, Counter, OrderedDict
from itertools import chain
from logging import INFO
from typing import cast

import utils.constants as constants
from utils.alias import Alias
from utils.config import config
from utils.db import sync_result_data
from utils.ffmpeg import check_ffmpeg_installed_status
from utils.frozen import is_url_frozen, mark_url_bad, mark_url_good
from utils.i18n import t
from utils.ip_checker import IPChecker
from utils.processing_status import status
from utils.speed import (
    create_speed_test_session,
    get_speed,
    get_speed_result,
    get_sort_result
)
from utils.tools import (
    format_name,
    get_name_value,
    check_url_by_keywords,
    get_total_urls,
    add_url_info,
    resource_path,
    get_name_urls_from_file,
    get_logger,
    get_datetime_now,
    get_url_host,
    check_ipv_type_match,
    custom_print,
    get_epg_url,
    get_logo_url,
    get_channel_epg_id,
    join_url,
    get_name_uri_from_dir,
    get_resolution_value,
    get_public_url,
    build_path_list,
    get_real_path,
    count_files_by_ext,
    close_logger_handlers,
    fast_get_ipv_type
)
from utils.types import ChannelData, OriginType, CategoryChannelData, WhitelistMaps
from utils.whitelist import is_url_whitelisted, get_whitelist_url, get_whitelist_total_count
from utils.scoring import compute_score
from utils.authenticity import fps_authenticity, resolution_authenticity, lower_resolution_tier
from utils.ffmpeg.deep_probe import measure_signals

channel_alias = Alias()
ip_checker = IPChecker()

logger = get_logger(constants.log_path)
location_list = config.location
isp_list = config.isp
open_supply = config.open_supply
open_filter_speed = config.open_filter_speed
min_speed = config.min_speed
open_filter_resolution = config.open_filter_resolution
min_resolution_value = config.min_resolution_value
resolution_speed_map = config.resolution_speed_map
open_history = config.open_history
open_local = config.open_local
open_rtmp = config.open_rtmp
retain_origin = ["whitelist", "hls"]

_TOTAL_URLS_CACHE_MAX_SIZE = 2048
_TOTAL_URLS_CACHE = OrderedDict()


class _LimitedLogger:
    def __init__(self, logger, limit):
        self.logger = logger
        self.limit = limit
        self.count = 0

    def info(self, *args, **kwargs):
        if self.count >= self.limit:
            return
        self.count += 1
        self.logger.info(*args, **kwargs)

    def debug(self, *args, **kwargs):
        self.logger.debug(*args, **kwargs)


def _build_total_urls_signature(info_list: list[ChannelData]) -> str:
    """
    Build a stable signature for a channel info list.
    """
    hasher = hashlib.sha1()
    for info in info_list or []:
        if not isinstance(info, dict):
            hasher.update(repr(info).encode("utf-8", errors="ignore"))
            hasher.update(b"\x1e")
            continue

        origin = info.get("origin") or ""
        extra_info = info.get("extra_info") or ""
        if origin not in retain_origin and not extra_info:
            extra_info = constants.origin_map.get(origin, "")

        hasher.update(
            "\x1f".join((
                str(info.get("id", "")),
                info.get("url") or "",
                origin,
                info.get("ipv_type") or "",
                extra_info,
            )).encode("utf-8", errors="ignore")
        )
        hasher.update(b"\x1e")

    return hasher.hexdigest()


def _get_total_urls_cached(
        info_list: list[ChannelData],
        ipv_type_prefer,
        origin_type_prefer,
        rtmp_type=None,
        apply_limit: bool = True,
) -> tuple:
    """
    Cached wrapper for `get_total_urls()`.
    """
    ipv_key = tuple(ipv_type_prefer or ())
    origin_key = tuple(origin_type_prefer or ())
    rtmp_key = tuple(rtmp_type or ())
    cache_key = (
        _build_total_urls_signature(info_list),
        ipv_key,
        origin_key,
        rtmp_key,
        bool(apply_limit),
        config.urls_limit,
    )
    cached = _TOTAL_URLS_CACHE.get(cache_key)
    if cached is not None:
        _TOTAL_URLS_CACHE.move_to_end(cache_key)
        return cached

    total_urls = tuple(get_total_urls(info_list, ipv_type_prefer, origin_type_prefer, rtmp_type, apply_limit))
    _TOTAL_URLS_CACHE[cache_key] = total_urls
    if len(_TOTAL_URLS_CACHE) > _TOTAL_URLS_CACHE_MAX_SIZE:
        _TOTAL_URLS_CACHE.popitem(last=False)
    return total_urls


def format_channel_data(url: str, origin: OriginType) -> ChannelData:
    """
    Format the channel data
    """
    url_partition = url.partition("$")
    url = url_partition[0]
    info = url_partition[2]
    if info and info.startswith("!"):
        origin = "whitelist"
        info = info[1:]
    return {
        "id": hash(url),
        "url": url,
        "host": get_url_host(url),
        "origin": cast(OriginType, origin),
        "ipv_type": None,
        "extra_info": info
    }


def check_channel_need_frozen(info) -> bool:
    """
    Check if the channel need to be frozen
    """
    delay = info.get("delay", 0)
    if delay == -1 or info.get("speed", 0) == 0:
        return True
    if info.get("resolution"):
        if get_resolution_value(info["resolution"]) < min_resolution_value:
            return True
    return False


def get_channel_data_from_file(channels, file, whitelist_maps, blacklist,
                               local_data=None, hls_data=None) -> CategoryChannelData:
    """
    Get the channel data from the file
    """
    current_category = ""
    matched_local_names = set()
    matched_hls_names = set()
    unmatch_category = t("content.unmatch_channel")

    def append_unmatch_data(name: str, info_list: list):
        category_dict = channels[unmatch_category]
        if name not in category_dict:
            category_dict[name] = []
        existing_urls = {d.get("url") for d in category_dict.get(name, []) if d.get("url")}
        for item in info_list:
            if not item:
                continue
            url = item.get("url")
            if not url or url in existing_urls:
                continue
            category_dict[name].append(item)
            existing_urls.add(url)

    for line in file:
        line = line.strip()
        if "#genre#" in line:
            current_category = re.split(r"[，,]", line, maxsplit=1)[0]
        else:
            name_value = get_name_value(
                line, pattern=constants.demo_txt_pattern, check_value=False
            )
            if name_value and name_value[0]:
                name = name_value[0]["name"]
                url = name_value[0]["value"]
                category_dict = channels[current_category]
                first_time = name not in category_dict
                if first_time:
                    category_dict[name] = []
                existing_urls = {d.get("url") for d in category_dict.get(name, []) if d.get("url")}

                if first_time:
                    for whitelist_url in get_whitelist_url(whitelist_maps, name):
                        formatted = format_channel_data(whitelist_url, "whitelist")
                        if formatted["url"] not in existing_urls:
                            category_dict[name].append(formatted)
                            existing_urls.add(formatted["url"])

                    if hls_data and name in hls_data:
                        matched_hls_names.add(name)
                        for hls_url in hls_data[name]:
                            formatted = format_channel_data(hls_url, "hls")
                            if formatted["url"] not in existing_urls:
                                category_dict[name].append(formatted)
                                existing_urls.add(formatted["url"])

                    if open_local and local_data:
                        alias_names = channel_alias.get(name)
                        alias_names.update([name, format_name(name)])
                        for alias_name in alias_names:
                            if alias_name in local_data:
                                matched_local_names.add(alias_name)
                                for local_url in local_data[alias_name]:
                                    if not check_url_by_keywords(local_url, blacklist):
                                        local_url_origin: OriginType = "whitelist" if is_url_whitelisted(whitelist_maps,
                                                                                                         local_url,
                                                                                                         name) else "local"
                                        formatted = format_channel_data(local_url, local_url_origin)
                                        if formatted["url"] not in existing_urls:
                                            category_dict[name].append(formatted)
                                            existing_urls.add(formatted["url"])
                            elif alias_name.startswith("re:"):
                                raw_pattern = alias_name[3:]
                                try:
                                    pattern = re.compile(raw_pattern)
                                    for local_name in local_data:
                                        if re.match(pattern, local_name):
                                            matched_local_names.add(local_name)
                                            for local_url in local_data[local_name]:
                                                if not check_url_by_keywords(local_url, blacklist):
                                                    local_url_origin: OriginType = "whitelist" if is_url_whitelisted(
                                                        whitelist_maps,
                                                        local_url,
                                                        name) else "local"
                                                    formatted = format_channel_data(local_url, local_url_origin)
                                                    if formatted["url"] not in existing_urls:
                                                        category_dict[name].append(formatted)
                                                        existing_urls.add(formatted["url"])
                                except re.error:
                                    pass
                if url:
                    if is_url_whitelisted(whitelist_maps, url, name):
                        formatted = format_channel_data(url, "whitelist")
                        if formatted["url"] not in existing_urls:
                            category_dict[name].append(formatted)
                            existing_urls.add(formatted["url"])
                    elif open_local and not check_url_by_keywords(url, blacklist):
                        formatted = format_channel_data(url, "local")
                        if formatted["url"] not in existing_urls:
                            category_dict[name].append(formatted)
                            existing_urls.add(formatted["url"])

    if config.open_unmatch_category:
        if open_local and local_data:
            for local_name, local_urls in local_data.items():
                if local_name in matched_local_names:
                    continue
                unmatch_local_urls = [
                    format_channel_data(local_url, "whitelist" if is_url_whitelisted(whitelist_maps, local_url,
                                                                                     local_name) else "local")
                    for local_url in local_urls
                    if not check_url_by_keywords(local_url, blacklist)
                ]
                if unmatch_local_urls:
                    append_unmatch_data(local_name, unmatch_local_urls)

        if hls_data and open_rtmp:
            for hls_name, hls_urls in hls_data.items():
                if hls_name in matched_hls_names:
                    continue
                unmatch_hls_urls = [format_channel_data(hls_url, "hls") for hls_url in hls_urls]
                if unmatch_hls_urls:
                    append_unmatch_data(hls_name, unmatch_hls_urls)
    return channels


def get_channel_items(whitelist_maps, blacklist) -> CategoryChannelData:
    """
    Get the channel items from the source file
    """
    user_source_file = resource_path(config.source_file)
    channels = defaultdict(lambda: defaultdict(list))
    hls_data = None
    if config.open_rtmp:
        hls_data = get_name_uri_from_dir(constants.hls_path)
    local_paths = build_path_list(constants.local_dir_path)
    local_data = get_name_urls_from_file([get_real_path(constants.local_path)] + local_paths)
    whitelist_count = get_whitelist_total_count(whitelist_maps)
    blacklist_count = len(blacklist)
    channel_logo_count = count_files_by_ext(resource_path(constants.channel_logo_path), [config.logo_type])
    if whitelist_count:
        logger.info(t("msg.whitelist_found").format(count=whitelist_count))
    if blacklist_count:
        logger.info(t("msg.blacklist_found").format(count=blacklist_count))
    if channel_logo_count:
        logger.info(t("msg.channel_logo_found").format(count=channel_logo_count))

    if os.path.exists(user_source_file):
        with open(user_source_file, "r", encoding="utf-8") as file:
            channels = get_channel_data_from_file(
                channels, file, whitelist_maps, blacklist, local_data, hls_data
            )

    source_name_targets = defaultdict(list)
    for cate, data in channels.items():
        for name in data.keys():
            source_name_targets[format_channel_name(name)].append((cate, name))

    if config.open_history and os.path.exists(constants.cache_path):
        unmatched_history = defaultdict(list)

        def _append_history_items(channel_data, info_list):
            urls = [url for item in channel_data if (url := item.get("url"))]
            for info in info_list:
                if not info:
                    continue
                info_url = info.get("url")
                try:
                    if info.get("origin") in retain_origin or check_url_by_keywords(info_url, blacklist):
                        continue
                    if check_channel_need_frozen(info):
                        mark_url_bad(info_url, initial=True)
                        continue
                except Exception:
                    pass
                if info_url and info_url not in urls:
                    channel_data.append(info)
                    urls.append(info_url)

        try:
            with gzip.open(constants.cache_path, "rb") as file:
                old_result = pickle.load(file) or {}
                for cate, data in old_result.items():
                    for name, info_list in data.items():
                        targets = source_name_targets.get(format_channel_name(name))
                        if targets:
                            for target_cate, target_name in targets:
                                channel_data = channels[target_cate][target_name]
                                _append_history_items(channel_data, info_list)
                                if not channel_data:
                                    for info in info_list:
                                        old_result_url = info.get("url") if info else None
                                        if info and info.get(
                                                "origin") not in retain_origin and old_result_url and not check_url_by_keywords(
                                            old_result_url, blacklist):
                                            channel_data.append(info)
                        else:
                            unmatched_history[name].extend(info_list)
        except Exception as e:
            logger.warning(t("msg.error_load_cache").format(info=e))

        if unmatched_history and config.open_unmatch_category:
            unmatch_category = t("content.unmatch_channel")
            for name, info_list in unmatched_history.items():
                append_data_to_info_data(
                    channels,
                    unmatch_category,
                    name,
                    info_list,
                    whitelist_maps=whitelist_maps,
                    blacklist=blacklist,
                    skip_validation=True,
                )
    return channels


def format_channel_name(name):
    """
    Format the channel name with sub and replace and lower
    """
    return channel_alias.get_primary(name)


def channel_name_is_equal(name1, name2):
    """
    Check if the channel name is equal
    """
    name1_format = format_channel_name(name1)
    name2_format = format_channel_name(name2)
    return name1_format == name2_format


def get_channel_results_by_name(name, data):
    """
    Get channel results from data by name
    """
    format_name = format_channel_name(name)
    results = data.get(format_name, [])
    return results


def get_channel_url(text):
    """
    Get the url from text
    """
    url = None
    url_search = constants.url_pattern.search(text)
    if url_search:
        url = url_search.group()
    return url


def init_info_data(data: dict, category: str, name: str) -> None:
    """
    Initialize channel info data structure if not exists
    """
    data.setdefault(category, {}).setdefault(name, [])


def append_data_to_info_data(
        info_data: dict,
        category: str,
        name: str,
        data: list,
        origin: str = None,
        whitelist_maps: WhitelistMaps = None,
        blacklist: list = None,
        ipv_type_data: dict = None,
        skip_validation: bool = False
) -> None:
    """
    Append channel data to total info data with deduplication and validation

    Args:
        info_data: The main data structure to update
        category: Category key for the data
        name: Name key within the category
        data: List of channel items to process
        origin: Default origin for items
        whitelist_maps: Maps of whitelist keywords
        blacklist: List of blacklist keywords
        ipv_type_data: Dictionary to cache IP type information
        skip_validation: If True, skip validation and directly append data
    """
    init_info_data(info_data, category, name)

    channel_list = info_data[category][name]
    existing_map = {info["url"]: idx for idx, info in enumerate(channel_list) if "url" in info}

    for item in data:
        try:
            channel_id = item.get("id") or hash(item["url"])
            raw_url = item.get("url")
            host = item.get("host") or (get_url_host(raw_url) if raw_url else None)
            date = item.get("date")
            delay = item.get("delay")
            speed = item.get("speed")
            resolution = item.get("resolution")
            url_origin = item.get("origin", origin)
            ipv_type = item.get("ipv_type")
            location = item.get("location")
            isp = item.get("isp")
            headers = item.get("headers")
            catchup = item.get("catchup")
            tvg_logo = item.get("tvg_logo")
            extra_info = item.get("extra_info", "")

            if not raw_url:
                continue

            normalized_url = raw_url
            if url_origin not in retain_origin:
                normalized_url = get_channel_url(raw_url)
                if not normalized_url:
                    continue
                if is_url_frozen(normalized_url):
                    continue
                if blacklist and check_url_by_keywords(normalized_url, blacklist):
                    continue

            if url_origin != "whitelist" and whitelist_maps and is_url_whitelisted(whitelist_maps, normalized_url,
                                                                                   name):
                url_origin = "whitelist"

            if skip_validation and url_origin not in retain_origin and not ipv_type:
                if ipv_type_data and host in ipv_type_data:
                    ipv_type = ipv_type_data[host]
                else:
                    ipv_type = fast_get_ipv_type(host)
                    if ipv_type_data is not None and host:
                        ipv_type_data[host] = ipv_type

            if normalized_url in existing_map:
                existing_idx = existing_map[normalized_url]
                existing_origin = channel_list[existing_idx].get("origin")
                if existing_origin != "whitelist" and url_origin == "whitelist":
                    channel_list[existing_idx] = {
                        "id": channel_id,
                        "url": normalized_url,
                        "host": host or get_url_host(normalized_url),
                        "date": date,
                        "delay": delay,
                        "speed": speed,
                        "resolution": resolution,
                        "origin": url_origin,
                        "ipv_type": ipv_type,
                        "location": location,
                        "isp": isp,
                        "headers": headers,
                        "catchup": catchup,
                        "tvg_logo": tvg_logo,
                        "extra_info": extra_info
                    }
                    continue
                else:
                    continue

            url = normalized_url
            supply = False

            if url_origin not in retain_origin:
                if not skip_validation:
                    if not ipv_type:
                        if ipv_type_data and host in ipv_type_data:
                            ipv_type = ipv_type_data[host]
                        else:
                            ipv_type = ip_checker.get_ipv_type(url)
                            if ipv_type_data is not None:
                                ipv_type_data[host] = ipv_type

                    if not check_ipv_type_match(ipv_type):
                        continue

                    if not location or not isp:
                        ip = ip_checker.get_ip(url)
                        if ip:
                            location, isp = ip_checker.find_map(ip)

                    if location and location_list and not any(item in location for item in location_list):
                        if not open_supply:
                            continue
                        supply = True

                    if isp and isp_list and not any(item in isp for item in isp_list):
                        if not open_supply:
                            continue
                        supply = True

            channel_list.append({
                "id": channel_id,
                "url": url,
                "host": host or get_url_host(url),
                "date": date,
                "delay": delay,
                "speed": speed,
                "resolution": resolution,
                "origin": url_origin,
                "ipv_type": ipv_type,
                "location": location,
                "isp": isp,
                "headers": headers,
                "catchup": catchup,
                "tvg_logo": tvg_logo,
                "extra_info": extra_info,
                "supply": supply
            })
            existing_map[url] = len(channel_list) - 1

        except Exception as e:
            logger.error(t("msg.error_append_channel_data").format(info=e))
            continue


def append_old_data_to_info_data(info_data, cate, name, data, whitelist_maps=None, blacklist=None, ipv_type_data=None):
    """
    Append old existed channel data to total info data
    """

    def append_and_print(items, origin, label):
        if items:
            append_data_to_info_data(
                info_data, cate, name, items,
                origin=origin if origin else None,
                whitelist_maps=whitelist_maps,
                blacklist=blacklist,
                ipv_type_data=ipv_type_data
            )
        items_len = len(items)
        if items_len > 0:
            logger.debug("%s: %s", label, items_len)

    whitelist_data = [item for item in data if item["origin"] == "whitelist"]
    append_and_print(whitelist_data, "whitelist", t("name.whitelist"))

    if open_local:
        local_data = [item for item in data if item["origin"] == "local"]
        append_and_print(local_data, "local", t("name.local"))

    if open_rtmp:
        hls_data = [item for item in data if item["origin"] == "hls"]
        append_and_print(hls_data, None, t("name.hls"))

    if open_history:
        history_data = [item for item in data if item["origin"] not in ["hls", "local", "whitelist"]]
        append_and_print(history_data, None, t("name.history"))


def print_channel_number(data: CategoryChannelData, cate: str, name: str):
    """
    Print channel number
    """
    channel_list = data.get(cate, {}).get(name, [])
    ipv4_count = len([channel for channel in channel_list if channel["ipv_type"] == "ipv4"])
    ipv6_count = len([channel for channel in channel_list if channel["ipv_type"] == "ipv6"])
    logger.debug("Channel '%s': IPv4: %d, IPv6: %d, %s: %d", name, ipv4_count, ipv6_count, t("name.total"), len(channel_list))


def append_total_data(
        items,
        data,
        subscribe_result=None,
        whitelist_maps=None,
        blacklist=None,
):
    """
    Append all method data to total info data
    """
    items = list(items)
    total_result = [
        ("subscribe", subscribe_result),
    ]
    unmatch_category = t("content.unmatch_channel")
    source_names = {
        format_channel_name(name)
        for cate, channel_obj in items
        if cate != unmatch_category
        for name in channel_obj.keys()
    }
    url_hosts_ipv_type = {}
    for obj in data.values():
        for value_list in obj.values():
            for value in value_list:
                if value_ipv_type := value.get("ipv_type", None):
                    url_hosts_ipv_type[get_url_host(value["url"])] = value_ipv_type
    for cate, channel_obj in items:
        if cate == unmatch_category:
            for name, old_info_list in channel_obj.items():
                if old_info_list:
                    append_data_to_info_data(
                        data,
                        cate,
                        name,
                        old_info_list,
                        whitelist_maps=whitelist_maps,
                        blacklist=blacklist,
                        ipv_type_data=url_hosts_ipv_type,
                        skip_validation=True,
                    )
            continue

        for name, old_info_list in channel_obj.items():
            logger.debug("Processing channel: %s", name)
            if old_info_list:
                append_old_data_to_info_data(data, cate, name, old_info_list, whitelist_maps=whitelist_maps,
                                             blacklist=blacklist,
                                             ipv_type_data=url_hosts_ipv_type)
            for method, result in total_result:
                if config.open_method[method]:
                    name_results = get_channel_results_by_name(name, result)
                    append_data_to_info_data(
                        data, cate, name, name_results, origin=method, whitelist_maps=whitelist_maps,
                        blacklist=blacklist,
                        ipv_type_data=url_hosts_ipv_type
                    )
                    logger.debug("%s: %d", t(f"name.{method}"), len(name_results))
            print_channel_number(data, cate, name)

    if config.open_unmatch_category and subscribe_result:
        unmatch_result = {
            name: info_list
            for name, info_list in subscribe_result.items()
            if name not in source_names
        }
        if unmatch_result:
            for name, info_list in unmatch_result.items():
                append_data_to_info_data(
                    data,
                    unmatch_category,
                    name,
                    info_list,
                    origin="subscribe",
                    whitelist_maps=whitelist_maps,
                    blacklist=blacklist,
                    ipv_type_data=url_hosts_ipv_type,
                    skip_validation=True,
                )


def is_valid_speed_result(info) -> bool:
    """
    Check if the speed test result is valid
    """
    try:
        delay = info.get("delay")
        if delay is None or delay == -1:
            return False

        res_str = info.get("resolution") or ""
        speed_val = info.get("speed", 0) or 0
        if not speed_val or math.isinf(speed_val):
            return False
        if open_filter_speed:
            if speed_val < resolution_speed_map.get(res_str, min_speed):
                return False

        if open_filter_resolution:
            try:
                res_value = get_resolution_value(res_str)
            except Exception:
                res_value = 0
            if res_value < min_resolution_value:
                return False

        return True
    except Exception:
        return False


# Deep-probe results for this run, keyed by
# (url, declared_resolution, lower_resolution, headers).
#
# deep_probe_pass() runs at the end of every per-source test_speed(), and
# main.py fans subscribe sources out with source_sem = Semaphore(5), so the same
# finalist URL is normally deep-probed once per source that carries it -- up to
# 5x the same decode work, writing identical values over identical dicts.
#
# A plain "already probed?" cache checked at entry does NOT fix this: the
# sources run concurrently, so all five look before any of them writes, miss,
# and then all spawn. The registry below tracks the in-flight task as well, so
# concurrent callers for one URL await the same spawn (single-flight) instead of
# racing to start their own.
_deep_probe_cache = {}      # key -> signals, filled once a probe finishes
_deep_probe_inflight = {}   # key -> asyncio.Task still running
_deep_probe_generation = 0  # bumped by reset; stale leaders must not write back


def reset_deep_probe_cache():
    """Drop memoised deep-probe results. Call once per update run."""
    global _deep_probe_generation
    _deep_probe_generation += 1
    _deep_probe_cache.clear()
    for task in list(_deep_probe_inflight.values()):
        if not task.done():
            task.cancel()
    _deep_probe_inflight.clear()


async def _probe_signals_cached(key, url, declared_res, lower, headers, frames, timeout, sem):
    """
    measure_signals() memoised per run and shared by concurrent callers.

    The semaphore is taken only by the caller that actually spawns, so followers
    waiting on an in-flight probe do not occupy probe slots.
    """
    cached = _deep_probe_cache.get(key)
    if cached is not None:
        return cached

    generation = _deep_probe_generation
    task = _deep_probe_inflight.get(key)
    if task is None:
        task = asyncio.ensure_future(
            _probe_signals_leader(
                key, url, declared_res, lower, headers, frames, timeout, sem, generation
            )
        )
        _deep_probe_inflight[key] = task
        # Only evict our own entry. A reset() (or a superseded key) can let a new
        # leader register under the same key before this callback fires; popping
        # unconditionally would evict that new task, silently breaking
        # single-flight and letting a third caller spawn a duplicate probe.
        task.add_done_callback(
            lambda t, k=key: _deep_probe_inflight.pop(k, None)
            if _deep_probe_inflight.get(k) is t else None
        )

    # shield: a follower being cancelled must not cancel the shared spawn.
    return await asyncio.shield(task)


async def _probe_signals_leader(key, url, declared_res, lower, headers, frames, timeout, sem,
                                generation):
    async with sem:
        signals = await measure_signals(
            url,
            declared_resolution=declared_res,
            lower_resolution=lower,
            headers=headers,
            frames=frames,
            timeout=timeout,
        )
    # Only publish if no reset happened mid-probe; otherwise this result belongs
    # to a finished run and must not be served to the next one.
    if generation == _deep_probe_generation:
        _deep_probe_cache[key] = signals
    return signals


async def _deep_probe_one(item, weights, auth_cfg, sem, logger=None):
    """Run deep-probe detectors on one result dict and attach authenticity fields.

    Both detectors are served by a single ffmpeg spawn (see
    utils/ffmpeg/deep_probe.measure_signals) rather than one process per
    detector: decode dominates probing cost, so halving the process count
    halves the work for identical signals. Results are additionally memoised
    and single-flighted per URL, because the per-source pipelines otherwise
    re-probe the same finalists concurrently.
    """
    url = item.get("url")
    if not url:
        return

    # Both factors already attached (same dict re-probed by a later source).
    if "a_res" in item and "a_fps" in item:
        return

    headers = (config.open_headers and item.get("headers")) or None
    frames = config.deep_probe_sample_frames
    timeout = config.deep_probe_timeout
    declared_res = item.get("resolution")
    declared_fps = item.get("fps")
    lower = lower_resolution_tier(declared_res)

    # The filtergraph depends on the declared/lower resolution pair, so those
    # are part of the key: two sources can list one URL under different
    # declared resolutions and legitimately need different comparisons. Headers
    # are included too -- the same URL with different headers can serve
    # different content.
    header_key = tuple(sorted(headers.items())) if headers else ()
    key = (url, declared_res, lower, header_key)

    signals = await _probe_signals_cached(
        key, url, declared_res, lower, headers, frames, timeout, sem
    )

    keep_ratio = signals.get("keep_ratio")
    if keep_ratio is not None and declared_fps:
        item["effective_fps"] = float(declared_fps) * keep_ratio
        item["a_fps"] = fps_authenticity(declared_fps, keep_ratio)

    ssim = signals.get("ssim")
    if ssim is not None and lower is not None:
        item["a_res"] = resolution_authenticity(
            declared_res, ssim, auth_cfg["ssim_low"], auth_cfg["ssim_high"]
        )
        item["effective_resolution"] = lower if item["a_res"] < 1.0 else declared_res

    if logger and ("a_res" in item or "a_fps" in item):
        logger.info(
            "Deep-probe: %s | res %s -> a_res=%.2f | fps %s -> a_fps=%.2f",
            url, declared_res, item.get("a_res", 1.0),
            declared_fps, item.get("a_fps", 1.0),
        )


async def deep_probe_pass(grouped_results, logger=None):
    """
    Deep-probe the top-N finalists per channel (by preliminary score) and attach
    a_res/a_fps/effective_* in place. No-op when disabled.
    """
    if not config.open_deep_probe:
        return
    warm = config.open_full_probe or (config.open_history and os.path.exists(constants.cache_path))
    if not warm:
        return
    weights = config.ranking_weights
    auth_cfg = config.authenticity_config
    top_n = config.deep_probe_top_n
    sem = asyncio.Semaphore(config.speed_test_limit)
    tasks = []
    for cate, names in grouped_results.items():
        for name, items in names.items():
            valid = [it for it in items if is_valid_speed_result(it)]
            valid.sort(key=lambda it: (compute_score(it, weights), it.get("speed") or 0), reverse=True)
            for it in valid[:top_n]:
                tasks.append(_deep_probe_one(it, weights, auth_cfg, sem, logger))
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_speed(data, ipv6=False, callback=None, on_task_complete=None):
    """
    Test speed of channel data
    """
    ipv6_proxy_url = None if (not config.open_ipv6 or ipv6) else constants.ipv6_proxy
    open_headers = config.open_headers
    open_full_speed_test = config.open_full_speed_test
    get_resolution = config.open_filter_resolution and check_ffmpeg_installed_status()
    concurrency = max(1, config.speed_test_limit)
    http_semaphore = asyncio.Semaphore(concurrency)
    # ponytail: match ffmpeg_concurrency, not a hardcoded 1. probe_url/ffmpeg_url
    # already bound native subprocess memory via get_ffmpeg_semaphore(); a tighter
    # outer gate of 1 only serializes probes, so at high total volume URLs time out
    # queued for the single slot (15s per-URL timeout) and get frozen — collapsing
    # per-channel results in full runs vs single-channel tests.
    probe_semaphore = asyncio.Semaphore(max(1, config.ffmpeg_concurrency))
    speed_log_handler = get_logger(constants.speed_test_log_path, level=INFO, init=True)
    result_log_handler = get_logger(constants.result_log_path, level=INFO, init=True)
    logger = _LimitedLogger(speed_log_handler, 10000)
    result_logger = _LimitedLogger(result_log_handler, 10000)

    total_tasks = sum(len(info_list) for channel_obj in data.values() for info_list in channel_obj.values())
    total_tasks_by_channel = defaultdict(int)
    for cate, channel_obj in data.items():
        for name, info_list in channel_obj.items():
            total_tasks_by_channel[(cate, name)] += len(info_list)
    completed = 0
    grouped_results = {}
    completed_by_channel = defaultdict(int)
    urls_limit = config.urls_limit
    valid_count_by_channel = defaultdict(int)
    stopped_channels = set()
    _status_log_counter = 0
    _status_log_threshold = max(1, total_tasks // 50)

    def handle_result(cate, name, info, result):
        nonlocal completed, _status_log_counter
        if cate not in grouped_results:
            grouped_results[cate] = {}
        if name not in grouped_results[cate]:
            grouped_results[cate][name] = []
        merged = {**info, **result}
        grouped_results[cate][name].append(merged)

        if check_channel_need_frozen(merged):
            mark_url_bad(merged.get("url"))
        else:
            mark_url_good(merged.get("url"))

        is_valid = is_valid_speed_result(merged)
        reached_limit = False
        if is_valid:
            valid_count_by_channel[(cate, name)] += 1
            if not open_full_speed_test and valid_count_by_channel[(cate, name)] >= urls_limit:
                stopped_channels.add((cate, name))
                reached_limit = valid_count_by_channel[(cate, name)] == urls_limit

            try:
                origin = merged.get('origin')
                origin_name = t(f"name.{origin}") if origin else origin
                result_logger.info(
                    f"ID: {merged.get('id')}, {t('name.name')}: {name}, "
                    f"{t('pbar.url')}: {merged.get('url')}, {t('name.from')}: {origin_name}, "
                    f"{t('name.ipv_type')}: {merged.get('ipv_type')}, {t('name.location')}: {merged.get('location')}, "
                    f"{t('name.isp')}: {merged.get('isp')}, "
                    f"{t('name.delay')}: {merged.get('delay') or -1} ms, {t('name.speed')}: {(merged.get('speed') or 0):.2f} M/s, "
                    f"{t('name.resolution')}: {merged.get('resolution')}, {t('name.fps')}: {merged.get('fps') or t('name.unknown')}, "
                    f"{t('name.video_codec')}: {merged.get('video_codec') or t('name.unknown')}, "
                    f"{t('name.audio_codec')}: {merged.get('audio_codec') or t('name.unknown')}"
                )
            except Exception:
                pass

        completed += 1
        completed_by_channel[(cate, name)] += 1

        _status_log_counter += 1
        if _status_log_counter >= _status_log_threshold or completed == 1 or completed == total_tasks:
            _status_log_counter = 0
            pct = int((completed / total_tasks) * 100) if total_tasks else 0
            status.set_phase(
                "speed_testing",
                progress=pct,
                completed_items=completed,
                total_items=total_tasks,
                tested_urls=completed,
            )
            status.set_current_item(category=cate, name=name, url=merged.get("url", ""))
            logger.debug(
                "Speed test: %d/%d (%d%%) — current: %s / %s — %s",
                completed, total_tasks, pct, cate, name, merged.get("url", ""),
            )

        is_channel_last = reached_limit or completed_by_channel[(cate, name)] >= total_tasks_by_channel.get((cate, name), 0)
        is_last = completed >= total_tasks

        if on_task_complete:
            try:
                on_task_complete(cate, name, merged, is_channel_last, is_last, is_valid)
            except Exception:
                pass

        if callback:
            try:
                callback()
            except Exception:
                pass

    def iter_items():
        for cate, channel_obj in data.items():
            for name, info_list in channel_obj.items():
                for info in info_list:
                    info['name'] = name
                    yield cate, name, info

    item_iterator = iter(iter_items())
    skipped = 0

    async with create_speed_test_session(concurrency) as session:
        async def worker():
            nonlocal skipped
            while True:
                try:
                    cate, name, info = next(item_iterator)
                except StopIteration:
                    return

                if (cate, name) in stopped_channels:
                    skipped += 1
                    continue
                result = {}
                try:
                    async with asyncio.timeout(config.speed_test_timeout):
                        result = await get_speed(
                            info,
                            headers=(open_headers and info.get("headers")) or None,
                            ipv6_proxy=ipv6_proxy_url,
                            filter_resolution=get_resolution,
                            timeout=config.speed_test_timeout,
                            logger=logger,
                            session=session,
                            http_semaphore=http_semaphore,
                            probe_semaphore=probe_semaphore,
                        )
                except TimeoutError:
                    result = {}
                except Exception:
                    result = {}
                handle_result(cate, name, info, result)

        workers = [
            asyncio.create_task(worker())
            for _ in range(min(concurrency, total_tasks))
        ]
        if workers:
            await asyncio.gather(*workers)

    if skipped and callback:
        callback(skipped)

    try:
        await deep_probe_pass(grouped_results, logger=logger)
    except Exception:
        logger.debug("deep_probe_pass failed", exc_info=True)

    close_logger_handlers(speed_log_handler)
    close_logger_handlers(result_log_handler)
    return grouped_results


def sort_channel_result(channel_data, result=None, filter_host=False, ipv6_support=True, cate=None, name=None):
    """
    Sort channel result
    """
    channel_result = defaultdict(lambda: defaultdict(list))
    categories = [cate] if cate else list(channel_data.keys())
    retain = retain_origin
    speed_lookup = get_speed_result
    sorter = get_sort_result
    unmatch_category = t("content.unmatch_channel")

    for c in categories:
        obj = channel_data.get(c, {}) or {}
        names = [name] if name else list(obj.keys())
        for n in names:
            values = obj.get(n) or []
            whitelist_result = []
            result_list = (result.get(c, {}).get(n, []) if result else [])

            if c == unmatch_category:
                seen_urls = set()
                for item in values:
                    url = item.get("url")
                    if url and url not in seen_urls:
                        channel_result[c][n].append(item)
                        seen_urls.add(url)
                continue

            if filter_host:
                merged_items = []
                for value in values:
                    origin = value.get("origin")
                    if origin in retain or (not ipv6_support and result and value.get("ipv_type") == "ipv6"):
                        whitelist_result.append(value)
                    else:
                        host = value.get("host")
                        merged = {**value, **(speed_lookup(host) or {})}
                        merged_items.append(merged)

                sorter_input = chain(result_list, merged_items) if merged_items else result_list
                total_result = whitelist_result + sorter(sorter_input, ipv6_support=ipv6_support)
            else:
                for value in values:
                    origin = value.get("origin")
                    if origin in retain or (not ipv6_support and result and value.get("ipv_type") == "ipv6"):
                        whitelist_result.append(value)

                total_result = whitelist_result + sorter(result_list, ipv6_support=ipv6_support)

            seen_urls = set()
            for item in total_result:
                url = item.get("url")
                if url and url not in seen_urls:
                    channel_result[c][n].append(item)
                    seen_urls.add(url)

    return channel_result


def generate_channel_statistic(logger, cate, name, values):
    """
    Generate channel statistic
    """
    total = len(values)
    valid_items = [
        v for v in values
        if is_valid_speed_result(v)
    ]
    valid = len(valid_items)
    valid_rate = (valid / total * 100) if total > 0 else 0
    ipv4_count = len([v for v in values if v.get("ipv_type") == "ipv4"])
    ipv6_count = len([v for v in values if v.get("ipv_type") == "ipv6"])
    min_delay = min((v.get("delay") for v in values if (v.get("delay") or -1) != -1), default=-1)
    max_speed = max(
        (v.get("speed") for v in values if (v.get("speed") or 0) > 0 and not math.isinf(v.get("speed"))),
        default=0
    )
    avg_speed = sum((v.get("speed") or 0) for v in valid_items) / valid if valid > 0 else 0
    max_resolution = max(
        (v.get("resolution") for v in values if v.get("resolution")),
        key=lambda r: get_resolution_value(r),
        default="None"
    )
    video_codecs = [v.get('video_codec') for v in values if v.get('video_codec')]
    audio_codecs = [v.get('audio_codec') for v in values if v.get('audio_codec')]
    fps_values = [float(v.get('fps')) for v in values if
                  v.get('fps') is not None and isinstance(v.get('fps'), (int, float, str)) and str(
                      v.get('fps')).replace('.', '').isdigit()]
    most_video = Counter(video_codecs).most_common(1)
    most_audio = Counter(audio_codecs).most_common(1)
    most_video_str = most_video[0][0] if most_video else t('name.unknown')
    most_audio_str = most_audio[0][0] if most_audio else t('name.unknown')
    avg_fps = (sum(fps_values) / len(fps_values)) if fps_values else None
    fps_str = f"{avg_fps:.2f}" if avg_fps is not None else t('name.unknown')
    header = f"{t('name.category')}: {cate} | {t('name.name')}: {name}"
    if config.open_full_speed_test:
        logger.info("%s | %s: %d | %s: %d | %s: %.2f%% | IPv4: %d | IPv6: %d",
                    header,
                    t('name.total'), total,
                    t('name.valid'), valid,
                    t('name.valid_percent'), valid_rate,
                    ipv4_count, ipv6_count)
    else:
        logger.info("%s | %s: %d | IPv4: %d | IPv6: %d",
                    header,
                    t('name.valid'), valid,
                    ipv4_count, ipv6_count)
    logger.info("  %s: %d ms | %s: %.2f M/s | %s: %.2f M/s | %s: %s | %s: %s | %s: %s | %s: %s",
                t('name.min_delay'), min_delay,
                t('name.max_speed'), max_speed,
                t('name.average_speed'), avg_speed,
                t('name.max_resolution'), max_resolution,
                t('name.avg_fps'), fps_str,
                t('name.video_codec'), most_video_str,
                t('name.audio_codec'), most_audio_str)


_WRITTEN_CONTENT_DIGESTS = {}


def _atomic_write_text_file(path: str, content: str) -> None:
    """Write ``content`` to ``path`` durably and atomically.

    Writes a sibling temp file (``<name>.tmp.<pid>.<random>``), flushes +
    fsyncs it, then ``os.replace``s the target.  On any failure the temp file
    is removed and the previous target content is left intact; the exception
    propagates so callers can tell the write did not commit (never fall back
    to a plain non-atomic ``open(path, "w")``).
    """
    target_dir = os.path.dirname(path) or "."
    os.makedirs(target_dir, exist_ok=True)
    prefix = f"{os.path.basename(path)}.tmp.{os.getpid()}."
    fd, tmp_path = tempfile.mkstemp(dir=target_dir, prefix=prefix, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as tmpf:
            tmpf.write(content)
            tmpf.flush()
            os.fsync(tmpf.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    try:
        os.chmod(path, 0o644)
    except Exception:
        pass


def _build_m3u_content(path: str, first_channel_name, data, content: str) -> str:
    """Render the M3U companion for the generated TXT ``content`` in memory.

    Mirrors ``utils.tools.convert_to_m3u`` so both files can be staged and
    replaced atomically without a half-written companion.
    """
    m3u_output = f'#EXTM3U x-tvg-url="{get_epg_url()}"\n' if config.open_epg else "#EXTM3U\n"
    current_group = None
    logo_url = get_logo_url()
    from_fanmingming = "https://raw.githubusercontent.com/fanmingming/live/main/tv" in logo_url
    for line in content.splitlines():
        trimmed_line = line.strip()
        if trimmed_line == "":
            continue
        if "#genre#" in trimmed_line:
            current_group = trimmed_line.replace(",#genre#", "").strip()
            continue
        try:
            original_channel_name, _, channel_link = map(
                str.strip, trimmed_line.partition(",")
            )
        except Exception:
            continue
        use_name = first_channel_name if current_group in (
            t("content.update_time"), t("content.update_running")
        ) else original_channel_name
        processed_channel_name = use_name
        if from_fanmingming:
            processed_channel_name = re.sub(
                r"(CCTV|CETV)-(\d+)(\+.*)?",
                lambda m: f"{m.group(1)}{m.group(2)}" + ("+" if m.group(3) else ""),
                use_name,
            )
        tvg_id = get_channel_epg_id(use_name) or processed_channel_name

        item_data = {}
        if data:
            item_list = data.get(original_channel_name, [])
            for item in item_list:
                if item["url"] == channel_link:
                    item_data = item
                    break
        channel_logo = ""
        if config.open_subscribe_logo and item_data:
            channel_logo = item_data.get("tvg_logo") or ""
        if not channel_logo:
            channel_logo = join_url(logo_url, f"{processed_channel_name}.{config.logo_type}")

        m3u_output += (
            f'#EXTINF:-1 tvg-id="{tvg_id}" tvg-name="{processed_channel_name}" '
            f'tvg-logo="{channel_logo}"'
        )
        if current_group:
            m3u_output += f' group-title="{current_group}"'
        if item_data:
            catchup = item_data.get("catchup")
            if catchup:
                for key, value in catchup.items():
                    m3u_output += f' {key}="{value}"'
        m3u_output += f",{original_channel_name}\n"
        item_headers = dict(item_data.get("headers") or {}) if item_data else {}
        if config.user_agent and "User-Agent" not in item_headers:
            item_headers["User-Agent"] = config.user_agent
        for key, value in item_headers.items():
            m3u_output += f"#EXTVLCOPT:http-{key.lower()}={value}\n"
        m3u_output += f"{channel_link}\n"
    return m3u_output


def _atomic_write_result_pair(path: str, content: str, m3u_content: str) -> None:
    """Stage both result TXT and its M3U companion, then replace together.

    Both temp files are flushed + fsynced before the first replace; if either
    replace fails the remaining temp file is cleaned up and the error
    propagates.  (The two renames cannot be one filesystem transaction, but
    all fallible preparation happens before either target is touched.)
    """
    txt_path = path
    m3u_path = os.path.splitext(path)[0] + ".m3u"
    txt_dir = os.path.dirname(txt_path) or "."
    m3u_dir = os.path.dirname(m3u_path) or "."
    os.makedirs(txt_dir, exist_ok=True)
    os.makedirs(m3u_dir, exist_ok=True)
    old_txt = None
    txt_existed = os.path.exists(txt_path)
    if txt_existed:
        with open(txt_path, "r", encoding="utf-8") as fh:
            old_txt = fh.read()
    txt_fd, txt_tmp = tempfile.mkstemp(
        dir=txt_dir, prefix=f"{os.path.basename(txt_path)}.tmp.{os.getpid()}.", suffix=".tmp"
    )
    m3u_tmp = None
    txt_replaced = False
    try:
        with os.fdopen(txt_fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        m3u_fd, m3u_tmp = tempfile.mkstemp(
            dir=m3u_dir, prefix=f"{os.path.basename(m3u_path)}.tmp.{os.getpid()}.", suffix=".tmp"
        )
        with os.fdopen(m3u_fd, "w", encoding="utf-8") as fish:
            fish.write(m3u_content)
            fish.flush()
            os.fsync(fish.fileno())
        os.replace(txt_tmp, txt_path)
        txt_tmp = None
        txt_replaced = True
        os.replace(m3u_tmp, m3u_path)
        m3u_tmp = None
    except BaseException:
        # Roll back the first rename if the companion rename failed so the
        # pair keeps its previous consistent contents (atomic temp write).
        if txt_replaced:
            if old_txt is not None:
                try:
                    _atomic_write_text_file(txt_path, old_txt)
                except Exception:
                    pass
            elif not txt_existed:
                try:
                    os.unlink(txt_path)
                except OSError:
                    pass
        for leftover in (txt_tmp, m3u_tmp):
            if leftover:
                try:
                    os.unlink(leftover)
                except OSError:
                    pass
        raise
    try:
        os.chmod(txt_path, 0o644)
    except Exception:
        pass
    try:
        os.chmod(m3u_path, 0o644)
    except Exception:
        pass


def process_write_content(
        path: str,
        data: CategoryChannelData,
        hls_url: str = None,
        open_empty_category: bool = False,
        ipv_type_prefer: list[str] = None,
        origin_type_prefer: list[str] = None,
        first_channel_name: str = None,
        enable_log: bool = False,
        is_last: bool = False,
):
    """
    Get channel write content
    :param path: write into path
    :param data: channel data
    :param hls_url: hls url
    :param open_empty_category: show empty category
    :param ipv_type_prefer: ipv type prefer
    :param origin_type_prefer: origin type prefer
    :param first_channel_name: the first channel name
    :param enable_log: enable log
    :param is_last: is last write
    """
    content = ""
    no_result_name = []
    first_cate = True
    result_data = defaultdict(list)
    custom_print.disable = not enable_log
    rtmp_type = ["hls"] if hls_url else []
    open_url_info = config.open_url_info
    unmatch_category = t("content.unmatch_channel")

    # Inject a real-time progress line at the top of the file while the update
    # pipeline is still running.  Clients that fetch the result during processing
    # can see the current phase, percentage and item being tested.
    if not is_last:
        try:
            from utils.processing_status import status as _pstatus
            _st = _pstatus.get()
            if _st.get("is_processing"):
                _phase_label = t(
                    f"progress.{_st['phase']}",
                    default=_st["phase"],
                )
                _pct = _st.get("progress", 0)
                _tested = _st.get("tested_urls", 0)
                _total_urls = _st.get("total_urls", 0)
                _name = _st.get("current_name", "")
                _url = _st.get("current_url", "")
                _parts = [f"⏳{_phase_label} {_pct}%"]
                if _total_urls:
                    _parts.append(f"({_tested}/{_total_urls})")
                if _name:
                    _parts.append(f"| {_name}")
                _progress_text = " ".join(_parts)
                content += f"{_progress_text},{_url or t('msg.waiting_tip')}\n"
        except Exception:
            pass
    for cate, channel_obj in data.items():
        content += f"{'\n\n' if not first_cate else ''}{cate},#genre#"
        first_cate = False
        channel_obj_keys = channel_obj.keys()
        for i, name in enumerate(channel_obj_keys):
            info_list = data.get(cate, {}).get(name, [])
            channel_urls = _get_total_urls_cached(
                info_list,
                ipv_type_prefer,
                origin_type_prefer,
                rtmp_type,
                apply_limit=cate != unmatch_category,
            )
            result_data[name].extend(channel_urls)
            if not channel_urls:
                if open_empty_category:
                    no_result_name.append(name)
                continue
            for item in channel_urls:
                item_url = item["url"]
                if open_url_info and item["extra_info"]:
                    item_url = add_url_info(item_url, item["extra_info"])
                total_item_url = f"{hls_url}/{item.get('id', hash(item.get('url', '')))}.m3u8" if hls_url else item_url
                content += f"\n{name},{total_item_url}"
    if open_empty_category and no_result_name and is_last:
        custom_print(f"\n{t("msg.no_result_channel")}")
        content += f"\n\n{t("content.no_result_channel")},#genre#"
        for i, name in enumerate(no_result_name):
            end_char = ", " if i < len(no_result_name) - 1 else ""
            custom_print(name, end=end_char)
            content += f"\n{name},url"
    render_hasher = hashlib.sha256(content.encode("utf-8"))
    render_hasher.update(
        repr((
            is_last,
            first_channel_name,
            config.open_epg,
            config.open_update_time,
            config.update_time_position,
            config.logo_url,
            config.logo_type,
            config.open_subscribe_logo,
            config.user_agent,
            config.cdn_url,
            get_public_url(),
        )).encode("utf-8")
    )
    render_signature = render_hasher.digest()
    m3u_path = os.path.splitext(path)[0] + ".m3u"
    if _WRITTEN_CONTENT_DIGESTS.get(path) == render_signature and os.path.exists(path) and os.path.exists(m3u_path):
        return False
    if config.open_update_time:
        update_time_item = next(
            (urls[0] for channel_obj in data.values()
             for info_list in channel_obj.values()
             if (urls := _get_total_urls_cached(
                info_list,
                ipv_type_prefer,
                origin_type_prefer,
                rtmp_type,
                apply_limit=True,
            ))),
            {"id": "id", "url": "url"}
        )
        now = get_datetime_now()
        update_time_item_url = update_time_item["url"]
        update_title = t("content.update_time") if is_last else t("content.update_running")
        if open_url_info and update_time_item["extra_info"]:
            update_time_item_url = add_url_info(update_time_item_url, update_time_item["extra_info"])
        value = f"{hls_url}/{update_time_item.get('id', hash(update_time_item.get('url', '')))}.m3u8" if hls_url else update_time_item_url
        if config.update_time_position == "top":
            content = f"{update_title},#genre#\n{now},{value}\n\n{content}"
        else:
            content += f"\n\n{update_title},#genre#\n{now},{value}"
    # Render M3U in memory before touching the target so a rendering error
    # cannot leave a new TXT next to a stale M3U.
    m3u_content = _build_m3u_content(path, first_channel_name, result_data, content)
    # Atomic pair write: failures propagate so the aggregator never updates
    # its in-memory result/store for a write that did not commit.
    _atomic_write_result_pair(path, content, m3u_content)
    _WRITTEN_CONTENT_DIGESTS[path] = render_signature
    return True


def write_channel_to_file(data, ipv6=False, first_channel_name=None, skip_print=False, is_last=False):
    """
    Write channel to file
    """
    try:
        if not skip_print:
            logger.info(t("msg.writing_result"))
        open_empty_category = config.open_empty_category
        ipv_type_prefer = list(config.ipv_type_prefer)
        if any(pref == "auto" for pref in ipv_type_prefer):
            ipv_type_prefer = ["ipv6", "ipv4"] if ipv6 else ["ipv4", "ipv6"]
        origin_type_prefer = config.origin_type_prefer
        hls_url = f"{get_public_url()}/hls"
        file_list = [
            {"path": config.final_file, "enable_log": True},
            {"path": constants.ipv4_result_path, "ipv_type_prefer": ["ipv4"]},
            {"path": constants.ipv6_result_path, "ipv_type_prefer": ["ipv6"]}
        ]
        if config.open_rtmp and not os.getenv("GITHUB_ACTIONS"):
            file_list += [
                {"path": constants.hls_result_path, "hls_url": hls_url},
                {
                    "path": constants.hls_ipv4_result_path,
                    "hls_url": hls_url,
                    "ipv_type_prefer": ["ipv4"]
                },
                {
                    "path": constants.hls_ipv6_result_path,
                    "hls_url": hls_url,
                    "ipv_type_prefer": ["ipv6"]
                },
            ]
            rtmp_rows = {}
            unmatch_category = t("content.unmatch_channel")
            for file in file_list:
                if not file.get("hls_url"):
                    continue
                file_ipv_type_prefer = file.get("ipv_type_prefer", ipv_type_prefer)
                for cate, channel_obj in data.items():
                    for info_list in channel_obj.values():
                        channel_urls = _get_total_urls_cached(
                            info_list,
                            file_ipv_type_prefer,
                            origin_type_prefer,
                            ["hls"],
                            apply_limit=cate != unmatch_category,
                        )
                        for item in channel_urls:
                            item_id = item.get("id")
                            if item_id is not None:
                                rtmp_rows[str(item_id)] = item
        hls_changed = False
        for file in file_list:
            target_dir = os.path.dirname(file["path"])
            if target_dir:
                os.makedirs(target_dir, exist_ok=True)
            changed = process_write_content(
                path=file["path"],
                data=data,
                hls_url=file.get("hls_url"),
                open_empty_category=open_empty_category,
                ipv_type_prefer=file.get("ipv_type_prefer", ipv_type_prefer),
                origin_type_prefer=origin_type_prefer,
                first_channel_name=first_channel_name,
                enable_log=file.get("enable_log", False),
                is_last=is_last
            )
            if file.get("hls_url") and changed:
                hls_changed = True
        if hls_changed:
            try:
                sync_result_data(constants.rtmp_data_path, rtmp_rows.values())
            except Exception as e:
                print(t("msg.write_error").format(info=e), flush=True)
        if not skip_print:
            logger.info(t("msg.write_success"))
    except Exception as e:
        # Propagate: callers (the aggregator) must know the write failed so
        # they do not update self.result / result_store with unpersisted state.
        logger.error(t("msg.write_error").format(info=e))
        raise
