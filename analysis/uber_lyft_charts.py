"""Draw the two pictures of the Uber and Lyft study from its published tables. The same rows give the same bytes.

Both are 640 wide with text of 18 or more, so that a phone shows them at a readable size. Names and numbers are next to
the marks, so nobody needs the colors to read them."""

from math import ceil

from analysis.report import clock, percentage, round_half_up, whole_seconds

NAMES = ("uber-lyft.svg", "uber-lyft-places.svg")
MAIN = "Every usable interval"
AREAS = {  # As in the tables, with what the name leaves out
    "New York City": "",
    "Central Manhattan": "below East 96th and West 110th Street",
    "Everywhere else": "the other boroughs and upper Manhattan",
}
COLUMNS = {"p50_seconds": (24, "Half the trips took up to"), "p90_seconds": (326, "Nine in ten took up to")}
PIXELS_PER_SECOND = 0.3
TOP, BOTTOM = 208, 348  # Of the panels with the weeks
SURFACE, INK, MUTED = "#0e1e2c", "#f7fafc", "#c1ceda"
COLORS = {"Uber": "#3987e5", "Lyft": "#c98500"}


def draw(tables: dict[str, list[dict]]) -> dict[str, str]:
    return dict(zip(NAMES, (sooner_picture(tables["areas"]), places_picture(tables)), strict=True))


def text(x: float, y: float, words: str, size: int = 18, weight: int = 400, color: str = MUTED, anchor: str = "") -> str:
    words = words.replace("&", "&amp;").replace("<", "&lt;")
    end = f' text-anchor="{anchor}"' if anchor else ""
    return f'    <text x="{x:g}" y="{y:g}" font-size="{size}" font-weight="{weight}" fill="{color}"{end}>{words}</text>'


def strong(x: float, y: float, words: str, size: int = 20) -> str:
    return text(x, y, words, size, 700, INK)


def picture(title: str, description: str, height: int, body: list[str]) -> str:
    size = f'width="640" height="{height}" viewBox="0 0 640 {height}"'
    return "\n".join([
        f'<svg xmlns="http://www.w3.org/2000/svg" {size} role="img" aria-labelledby="title desc">',
        f'  <title id="title">{title}</title>',
        f'  <desc id="desc">{description}</desc>',
        f'  <rect width="640" height="{height}" rx="16" fill="{SURFACE}"/>',
        '  <g font-family="Segoe UI, Arial, sans-serif">',
        strong(24, 44, title, 25),
        *body,
        "  </g>",
        "</svg>",
        "",
    ])  # fmt: skip


def sooner_picture(areas: list[dict]) -> str:
    """Compare both services at the median and at the 90th percentile, in the city and in its two parts."""
    rows = {(row["area"], row["service"]): row for row in areas if row["rule"] == MAIN}
    month = spoken(areas[0]["month"])
    trips = sum(rows["New York City", service]["usable"] for service in COLORS)
    body = [text(24, 73, f"Who was sooner? Minutes and seconds, {month}", 19)]
    body += [text(x, 112, heading, 19, 600, INK) for x, heading in COLUMNS.values()]
    said, y = [], 148
    for area, note in AREAS.items():
        body.append(strong(24, y, area))
        if note:
            body.append(text(24 + 11.2 * len(area), y, note))
        for column, (x, heading) in COLUMNS.items():
            times = {service: rows[area, service][column] for service in COLORS}
            body += pair_of_bars(times, x, y + 10, f"{area}/{column}")
            spelled = ", ".join(f"{service} {clock(seconds)}" for service, seconds in times.items())
            said.append(f"{area}, {heading.lower()}: {spelled}")
        y += 98
    body.append(text(24, y + 6, f"{trips / 1e6:.1f} million trips in TLC’s files."))
    body.append(text(24, y + 32, "A request that ended without a pickup is not in them."))
    description = f"Minutes from request to pickup on completed trips in {month}. {'. '.join(said)}."
    return picture("Uber or Lyft: request to pickup, completed trips", description, y + 52, body)


def pair_of_bars(times: dict[str, float], x: int, y: int, key: str) -> list[str]:
    """Draw one bar per service with its name inside and its time at the end. The shorter one says sooner."""
    shown, lines = {service: whole_seconds(seconds) for service, seconds in times.items()}, []
    for number, (service, seconds) in enumerate(times.items()):
        sooner = shown[service] < max(shown.values())
        top, width = y + 28 * number, seconds * PIXELS_PER_SECOND
        data = f'data-bar="{key}/{service}" data-seconds="{seconds}" data-sooner="{"yes" if sooner else "no"}"'
        lines.append(f'    <rect x="{x}" y="{top}" height="24" rx="4" fill="{COLORS[service]}" {data} width="{width:.2f}"/>')
        lines.append(text(x + 9, top + 18, service, 18, 700, SURFACE))
        time_at, time = round(x + width + 9, 1), clock(seconds)
        lines.append(strong(time_at, top + 19, time) if sooner else text(time_at, top + 19, time, 20))
        if sooner:
            lines.append(text(round(x + width + 62, 1), top + 18, "sooner", 18, 600, INK))
    return lines


def places_picture(tables: dict[str, list[dict]]) -> str:
    """Show the first places side by side: how many long pickups a day, and their share for each service in four weeks.

    The space between the two lines is the difference between the services. Where they cross, it is not stable."""
    places = [row for row in tables["first_places"] if row["rule"] == MAIN]
    shares = [{service: weekly_shares(tables, place, service) for service in COLORS} for place in places]
    highest = max((share for both in shares for weeks in both.values() for share in weeks), default=0)
    limit = max(0.5, ceil(highest * 10) / 10)
    body, said = [text(24, 73, "Share over 10 minutes from request to pickup, by week", 19)], []
    for number, (place, both) in enumerate(zip(places, shares, strict=True)):
        left, hours = 24 + 204 * number, place["hours"].replace("-", "–")
        body.append(strong(left, 116, place["zone"], min(20, int(184 / (0.53 * len(place["zone"]))))))
        body.append(text(left, 141, f"{place['day_type']}s, {hours} h"))
        body.append(strong(left, 172, f"{round_half_up(repr(place['per_day']), 0):,} a day"))
        body.append(text(left, 194, "over 10 minutes"))
        month = {service: zone_hours_row(tables, place, service) for service in COLORS}
        body += panel(place, both, month, left, limit)
        if not number:
            body.append(text(left, round(height_of(0.2, limit) + 20, 1), "1 in 5"))
        for service, weeks in both.items():
            spelled = ", ".join(f"{round_half_up(repr(share * 100), 0)}%" for share in weeks)
            said.append(f"{place['zone']}, {place['day_type']}s, {hours} h, {service}: {spelled}")
    period = tables["areas"][0]["month"]
    body.append(text(24, BOTTOM + 60, f"{spoken(period)}. Weeks 1 to 4 have seven days each, from {spoken(period, 1)}."))
    body.append(text(24, BOTTOM + 86, "The percentages are for the whole month. Source: TLC."))
    description = f"Share of completed trips with more than ten minutes from request to pickup, in four weeks. {'. '.join(said)}."
    return picture("Long pickups on completed trips: where to look", description, BOTTOM + 106, body)


def height_of(share: float, limit: float) -> float:
    return BOTTOM - share / limit * (BOTTOM - TOP)


def panel(place: dict, both: dict[str, list[float]], month: dict[str, dict], left: int, limit: float) -> list[str]:
    """Draw the four weeks of both services, and the share that each week had to reach."""
    fifth = height_of(0.2, limit)
    lines = [f'    <path d="M{left} {BOTTOM} H{left + 100}" stroke="{MUTED}" stroke-width="1"/>']
    lines.append(f'    <path d="M{left} {fifth:.1f} H{left + 100}" stroke="{MUTED}" stroke-width="1.5" stroke-dasharray="4 4"/>')
    lines += [text(left + 8 + 28 * week, BOTTOM + 22, str(week + 1), anchor="middle") for week in range(4)]
    ends = {}
    for service, weeks in both.items():
        points = [(left + 8 + 28 * week, height_of(share, limit)) for week, share in enumerate(weeks)]
        path = " L".join(f"{x} {y:.1f}" for x, y in points)
        lines.append(f'    <path d="M{path}" fill="none" stroke="{COLORS[service]}" stroke-width="3"/>')
        key = f"{place['zone_id']}/{place['day_type']}/{place['hours']}/{service}"
        lines += [mark(service, *point, f"{key}/{week + 1}", weeks[week]) for week, point in enumerate(points)]
        ends[service] = points[-1][1]
    for service, y in apart(ends, 23).items():
        share = percentage(month[service]["over_10_min"], month[service]["usable"], 0)
        lines.append(text(left + 106, round(y + 6, 1), f"{service} {share}", 18, 600, INK))
    return lines


def zone_hours_row(tables: dict[str, list[dict]], place: dict, service: str) -> dict:
    keys = {"service": service} | {key: place[key] for key in ("zone_id", "day_type", "hours")}
    [row] = [row for row in tables["zone_hours"] if all(row[key] == value for key, value in keys.items())]
    return row


def weekly_shares(tables: dict[str, list[dict]], place: dict, service: str) -> list[float]:
    keys = {"service": service} | {key: place[key] for key in ("zone_id", "day_type", "hours")}
    rows = [row for row in tables["recurrent_weeks"] if all(row[key] == value for key, value in keys.items())]
    return [row["over_10_min"] / row["usable"] for row in sorted(rows, key=lambda row: row["week"])]


def apart(ends: dict[str, float], least: int) -> dict[str, float]:
    """Move two labels away from each other when their lines end too close."""
    (upper, high), (lower, low) = sorted(ends.items(), key=lambda end: end[1])
    missing = max(0, least - (low - high)) / 2
    return {upper: high - missing, lower: low + missing}


def mark(service: str, x: float, y: float, key: str, share: float) -> str:
    """A circle for Uber and a diamond for Lyft, so that the shape says the service too."""
    data = f'fill="{COLORS[service]}" stroke="{SURFACE}" stroke-width="2" data-mark="{key}" data-share="{share:.4f}"'
    if service == "Uber":
        return f'    <circle cx="{x}" cy="{y:.1f}" r="7" {data}/>'
    return f'    <path d="M{x} {y - 9:.1f} L{x + 9} {y:.1f} L{x} {y + 9:.1f} L{x - 9} {y:.1f} Z" {data}/>'


def spoken(month: str, day: int | None = None) -> str:
    """Write 2026-10 as October 2026, or as October 1."""
    names = ("January", "February", "March", "April", "May", "June", "July")
    names += ("August", "September", "October", "November", "December")
    name = names[int(month[5:]) - 1]
    return f"{name} {day}" if day else f"{name} {month[:4]}"
