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
COLUMNS = {"p50_seconds": (24, "Half the trips took up to"), "p90_seconds": (290, "Nine in ten took up to")}
PIXELS_PER_SECOND = 0.28
PIXELS_PER_SHARE = 160  # In the picture of the weeks. Every panel has this scale and the height that it needs.
FIRST, WEEK, MONTH = 122, 50, 222  # Where the first week is, and how far the next week and the next month are
SURFACE, INK, MUTED = "#0e1e2c", "#f7fafc", "#c1ceda"
COLORS = {"Uber": "#3987e5", "Lyft": "#c98500"}


def draw(months: list[dict[str, list[dict]]], clear: int) -> dict[str, str]:
    """The first picture shows the first of these months. The second one shows its places in all of them.

    Under clear seconds of difference, the first one does not say who was sooner."""
    return dict(zip(NAMES, (sooner_picture(months[0]["areas"], clear), places_picture(months)), strict=True))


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


def sooner_picture(areas: list[dict], clear: int) -> str:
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
            close = abs(whole_seconds(times["Uber"]) - whole_seconds(times["Lyft"])) < clear
            body += pair_of_bars(times, x, y + 10, f"{area}/{column}", close)
            spelled = ", ".join(f"{service} {clock(seconds)}" for service, seconds in times.items())
            said.append(f"{area}, {heading.lower()}: {spelled}{', too close to call' if close else ''}")
        y += 98
    body.append(text(24, y + 6, f"{trips / 1e6:.1f} million trips in TLC’s files."))
    body.append(text(24, y + 32, "A request that ended without a pickup is not in them."))
    if any(line.endswith("too close to call") for line in said):
        y += 26
        body.append(text(24, y + 32, f"Too close to call: less than {clear} seconds apart."))
    description = f"Minutes from request to pickup on completed trips in {month}. {'. '.join(said)}."
    return picture("Uber or Lyft: request to pickup, completed trips", description, y + 52, body)


def pair_of_bars(times: dict[str, float], x: int, y: int, key: str, close: bool) -> list[str]:
    """Draw one bar per service with its name inside and its time at the end. The shorter one says sooner.

    When it is too close to call, both times look the same, and one label stands next to the two of them."""
    lines = []
    for number, (service, seconds) in enumerate(times.items()):
        sooner = not close and seconds == min(times.values())
        top, width = y + 28 * number, seconds * PIXELS_PER_SECOND
        data = f'data-bar="{key}/{service}" data-seconds="{seconds}" data-sooner="{"close" if close else "yes" if sooner else "no"}"'
        lines.append(f'    <rect x="{x}" y="{top}" height="24" rx="4" fill="{COLORS[service]}" {data} width="{width:.2f}"/>')
        lines.append(text(x + 9, top + 18, service, 18, 700, SURFACE))
        time_at, time = round(x + width + 9, 1), clock(seconds)
        lines.append(strong(time_at, top + 19, time) if sooner else text(time_at, top + 19, time, 20))
        if sooner:
            lines.append(text(round(x + width + 62, 1), top + 18, "sooner", 18, 600, INK))
    if close:
        label = round(x + max(times.values()) * PIXELS_PER_SECOND + 62, 1)
        lines += [text(label, y + 18 + 28 * number, words, 18, 600, INK) for number, words in enumerate(("too close", "to call"))]
    return lines


def places_picture(months: list[dict[str, list[dict]]]) -> str:
    """Show the first places of the first month week by week, one under the other, in the order of the calendar.

    The space between the two lines is the difference between the services. Where they cross, it is not stable."""
    places = [row for row in months[0]["first_places"] if row["rule"] == MAIN]
    months = sorted(months, key=lambda tables: tables["areas"][0]["month"])
    body, said, top = [text(24, 73, "Share over 10 minutes from request to pickup, by week", 19)], [], 96
    for number, place in enumerate(places):
        shares = {service: [weekly_shares(tables, place, service) for tables in months] for service in COLORS}
        highest = max(share for weeks in shares.values() for month in weeks for share in month)
        bottom = top + 32 + round(max(0.3, ceil(highest * 10) / 10) * PIXELS_PER_SHARE)
        body += heading(place, shares, top + 18)
        body += panel(place, shares, months, bottom)
        if not number:
            middle = FIRST + (MONTH * (len(months) - 1) + 3 * WEEK) / 2
            body.append(text(middle, bottom - 0.2 * PIXELS_PER_SHARE + 20, "1 in 5", anchor="middle"))
        for service, each in shares.items():
            for tables, weeks in zip(months, each, strict=True):
                spelled = ", ".join(f"{round_half_up(repr(share * 100), 0)}%" for share in weeks)
                name = spoken(tables["areas"][0]["month"]).split()[0]
                said.append(f"{place['zone']}, {place['day_type']}s, {hours_of(place)}, {name}, {service}: {spelled}")
        top = bottom + 24
    for position, tables in enumerate(months):
        left = FIRST + MONTH * position
        body += [text(left + WEEK * week, top, str(week + 1), anchor="middle") for week in range(4)]
        name = spoken(tables["areas"][0]["month"])
        body.append(text(left + 1.5 * WEEK, top + 25, name, 18, 600, INK, "middle"))
    body.append(text(24, top + 64, "Slow: at least 1 in 5 trips of each service took over 10 minutes."))
    body.append(text(24, top + 90, "Seven-day weeks from the 1st. Percentages: whole month. Source: TLC."))
    description = f"Share of completed trips with more than ten minutes from request to pickup, by week. {'. '.join(said)}."
    return picture("Long pickups on completed trips: where to look", description, top + 110, body)


def hours_of(place: dict) -> str:
    return f"{place['hours'].replace('-', '–')} h"


def heading(place: dict, shares: dict[str, list[list[float]]], y: int) -> list[str]:
    """Name the place, and say in how many weeks it was slow for both services."""
    slow = [min(both) >= 0.2 for month in zip(*shares.values(), strict=True) for both in zip(*month, strict=True)]
    size = min(20, int(230 / (0.56 * len(place["zone"]))))
    when = f'<tspan dx="12" font-size="18" font-weight="400" fill="{MUTED}">{place["day_type"]}s, {hours_of(place)}</tspan>'
    return [
        strong(24, y, place["zone"], size).replace("</text>", f"{when}</text>"),
        text(616, y, f"slow in {sum(slow)} of {len(slow)} weeks", 18, 600, INK, "end"),
    ]


def panel(place: dict, shares: dict[str, list[list[float]]], months: list[dict[str, list[dict]]], bottom: int) -> list[str]:
    """Draw the weeks of both services, and the share that each week had to reach. No line joins two months."""
    left, right = FIRST - 12, FIRST + MONTH * (len(months) - 1) + 3 * WEEK + 12
    fifth, cell = bottom - 0.2 * PIXELS_PER_SHARE, f"{place['zone_id']}/{place['day_type']}/{place['hours']}"
    lines = [f'    <g data-panel="{cell}" data-bottom="{bottom}">']
    lines.append(f'    <path d="M{left} {bottom} H{right}" stroke="{MUTED}" stroke-width="1"/>')
    lines.append(f'    <path d="M{left} {fifth:g} H{right}" stroke="{MUTED}" stroke-width="1.5" stroke-dasharray="4 4"/>')
    for position, tables in enumerate(months):
        month, ends = tables["areas"][0]["month"], {}
        for service, each in shares.items():
            points = [(FIRST + MONTH * position + WEEK * week, share * PIXELS_PER_SHARE) for week, share in enumerate(each[position])]
            path = " L".join(f"{x} {bottom - above:.1f}" for x, above in points)
            lines.append(f'    <path d="M{path}" fill="none" stroke="{COLORS[service]}" stroke-width="3"/>')
            for week, (x, above) in enumerate(points):
                lines.append(mark(service, x, bottom - above, f"{month}/{cell}/{service}/{week + 1}", each[position][week], above))
            ends[service] = bottom - points[-1 if position == len(months) - 1 else 0][1]
        lines += labels(tables, place, ends, right if position == len(months) - 1 else None)
    return [*lines, "    </g>"]


def labels(tables: dict[str, list[dict]], place: dict, ends: dict[str, float], right: int | None) -> list[str]:
    """Write the share of the whole month next to the last week, or before the first one."""
    lines, (x, anchor) = [], (right + 4, "") if right else (FIRST - 16, "end")
    for service, y in apart(ends, 22).items():
        row = zone_hours_row(tables, place, service)
        share = percentage(row["over_10_min"], row["usable"], 0)
        lines.append(text(x, round(y + 6, 1), f"{service} {share}", 18, 600, INK, anchor))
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


def mark(service: str, x: float, y: float, key: str, share: float, above: float) -> str:
    """A circle for Uber and a diamond for Lyft, so that the shape says the service too."""
    data = f'fill="{COLORS[service]}" stroke="{SURFACE}" stroke-width="2"'
    data += f' data-mark="{key}" data-share="{share:.4f}" data-above="{above:.1f}"'
    if service == "Uber":
        return f'    <circle cx="{x}" cy="{y:.1f}" r="7" {data}/>'
    return f'    <path d="M{x} {y - 9:.1f} L{x + 9} {y:.1f} L{x} {y + 9:.1f} L{x - 9} {y:.1f} Z" {data}/>'


def spoken(month: str) -> str:
    """Write 2026-10 as October 2026."""
    names = ("January", "February", "March", "April", "May", "June", "July")
    names += ("August", "September", "October", "November", "December")
    return f"{names[int(month[5:]) - 1]} {month[:4]}"
