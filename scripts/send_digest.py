#!/usr/bin/env python3
"""
send_digest.py
─────────────────────────────────────────────────────────────────────────────
Reads flipp_history.csv + statcan_data.json, scores every current flyer price
against the Ontario average, picks the top deals, builds an HTML email, and
creates a draft campaign in MailerLite ready for you to review and send.

Run manually or via GitHub Actions every Monday morning.
Requires: MAILERLITE_API_KEY environment variable
─────────────────────────────────────────────────────────────────────────────
"""

import csv, json, os, math, urllib.request, urllib.error
from datetime import date, timedelta
from collections import defaultdict

SCRIPT_DIR   = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT    = os.path.dirname(SCRIPT_DIR)
DATA_DIR     = os.path.join(REPO_ROOT, 'data')
HISTORY_CSV      = os.path.join(DATA_DIR, 'flipp_history.csv')
STATCAN_FILE     = os.path.join(DATA_DIR, 'statcan_data.json')
FLIPP_FILE       = os.path.join(DATA_DIR, 'flipp_averages.json')
BASELINES_FILE   = os.path.join(DATA_DIR, 'retail_baselines.json')
EMAIL_TEMPLATE   = os.path.join(SCRIPT_DIR, 'email_template.html')

MAILERLITE_API_KEY = os.environ.get('MAILERLITE_API_KEY', '')
ONTARIO_GROUP_ID   = '182297132531713316'
PAID_GROUP_ID      = '194513284349559924'  # Ontario - Paid
STRIPE_LINK        = 'https://buy.stripe.com/00w6oH5y72Ys5KT0cnd7q00'
FROM_EMAIL         = 'deals@isthatadeal.ca'
FROM_NAME          = 'Is That a Deal?'

import zoneinfo
TODAY     = date.today()
try:
    _eastern = zoneinfo.ZoneInfo('America/Toronto')
    from datetime import datetime as _dt
    TODAY = _dt.now(_eastern).date()
except Exception:
    pass  # fall back to UTC if zoneinfo unavailable

STORE_FLYER_URLS = {
    'food basics':                  'https://www.foodbasics.ca/flyer',
    'freshco':                      'https://www.freshco.com/flyer',
    'chalo freshco':                'https://www.freshco.com/flyer',
    'metro':                        'https://www.metro.ca/en/online-grocery/flyer',
    'no frills':                    'https://www.nofrills.ca/en/print-flyer',
    'walmart':                      'https://www.walmart.ca/en/flyer',
    'loblaws':                      'https://www.loblaws.ca/en/print-flyer',
    'sobeys':                       'https://www.sobeys.com/flyer',
    'real canadian superstore':     'https://www.realcanadiansuperstore.ca/en/print-flyer',
    'superstore':                   'https://www.realcanadiansuperstore.ca/en/print-flyer',
    'fortinos':                     'https://www.fortinos.ca/en/print-flyer',
    'zehrs':                        'https://www.zehrs.ca/en/print-flyer',
    'your independent grocer':      'https://www.yourindependentgrocer.ca/en/print-flyer',
    'independent grocer':           'https://www.yourindependentgrocer.ca/en/print-flyer',
    'independent city market':      'https://www.yourindependentgrocer.ca/en/print-flyer',
    'valumart':                     'https://www.loblaws.ca/en/print-flyer',
    'valu-mart':                    'https://www.loblaws.ca/en/print-flyer',
    'giant tiger':                  'https://www.gianttiger.com/en/flyer',
}

def store_link(store_name, expiry_text):
    """Return store line HTML with flyer link if available."""
    url = STORE_FLYER_URLS.get(store_name.lower().strip())
    if url:
        store_html = f'<a href="{url}" style="color:inherit;text-decoration:underline;text-underline-offset:2px">{store_name} ↗</a>'
    else:
        store_html = store_name
    return store_html + (' · ' + expiry_text if expiry_text else '')
WEEK_AGO  = TODAY - timedelta(days=7)
SITE_URL      = 'https://isthatadeal.ca'

# ── Canonical Flipp URL builder ───────────────────────────────────────────────
import re as _re, datetime as _dt

_POSTAL_TO_CITY = {
    'M': 'toronto-on',
    'L': 'toronto-on',   # GTA/Brampton/Mississauga — use toronto-on as canonical
    'K': 'ottawa-on',
    'N': 'waterloo-on',
}

def _fmt_flipp_date(iso_str):
    """Convert ISO datetime string to Flipp date slug, e.g. 'thursday-mar-19'."""
    if not iso_str:
        return ''
    try:
        dt = _dt.datetime.fromisoformat(iso_str.replace('Z', '+00:00'))
        et = dt.astimezone(_dt.timezone(_dt.timedelta(hours=-4)))
        day = et.strftime('%A').lower()
        month = et.strftime('%b').lower()
        num = str(et.day)
        return f'{day}-{month}-{num}'
    except Exception:
        return ''

def make_flipp_url(item_id, store, postal_code, valid_from, valid_to, flyer_id=''):
    """Disabled as of Oct 19 — verified (via WebFetch) that neither the dated-slug
    'canonical' format nor the legacy ?flyer_id= format resolve on flipp.com anymore;
    both return Flipp's generic error page even with real, freshly-fetched valid_from/
    valid_to. The backflipp.wishabi.com API we use for collection doesn't expose any
    field that reconstructs a working flipp.com deep-link. Returning '' so the review
    page shows the honest "No Flipp verify link available" message instead of a dead
    link. If Flipp's real item-page URL scheme is ever identified, rebuild this."""
    return ''
VERIFY_FILE       = 'digest_verify_2833151ff2ae0f3d.html'  # secret review URL — do not share
PAID_TOP20_FILE   = 'digest_paid_itad889975.html'          # secret paid top 20 URL — do not share

# ── Load StatCan averages ─────────────────────────────────────────────────────
def load_statcan():
    with open(STATCAN_FILE) as f:
        raw = json.load(f)
    ont = raw.get('data', {}).get('Ontario', {})
    # key → {avg, lo, hi}
    return {k: v for k, v in ont.items() if v.get('avg')}

# ── Load Flipp averages ───────────────────────────────────────────────────────
def load_flipp():
    if not os.path.exists(FLIPP_FILE):
        return {}
    with open(FLIPP_FILE) as f:
        raw = json.load(f)
    return raw.get('cuts', {})

# ── Load manually-verified retail baselines ───────────────────────────────────
def load_retail_baselines():
    if not os.path.exists(BASELINES_FILE):
        return {}
    with open(BASELINES_FILE) as f:
        raw = json.load(f)
    return raw.get('cuts', {})

# ── Score recent flyer prices ─────────────────────────────────────────────────

# Realistic retail price ranges ($/kg) for Ontario grocery items
# Used to catch obviously wrong data points
REALISTIC_RANGES = {
    'beef':     (5.0,  80.0),
    'pork':     (4.0,  50.0),
    'chicken':  (3.5,  25.0),  # floor lowered: drumsticks at $1.99/lb = $4.39/kg is a real deal
    'turkey':   (5.0,  25.0),
    'lamb':     (10.0, 60.0),  # floor lowered: bone-in leg at $5.99/lb = $13.21/kg is real
    'veal':     (6.0,  60.0),
    'salmon':   (7.0,  45.0),
    'shrimp':   (5.0,  40.0),
    'default':  (0.50, 100.0),
}

def realistic_range(cut_key):
    k = cut_key.lower()
    for prefix, rng in REALISTIC_RANGES.items():
        if prefix in k:
            return rng
    return REALISTIC_RANGES['default']

# ── Category multipliers for weighted deal scoring ───────────────────────────
def get_category_multiplier(cut_key):
    """Return a category importance multiplier for the given cut_key.
    Substring matching on cut_key; highest match wins; default 1.0.
    """
    k = cut_key.lower()
    best = 1.0
    # Beef — 1.5
    if any(t in k for t in ['ribeye', 'striploin', 'sirloin', 'tenderloin',
                              'ground_beef', 'chuck', 'brisket', 'flank', 'beef', 'steak', 'lamb']):
        best = max(best, 1.5)
    # Pork / Chicken / Turkey / Bacon / Ham — 1.4
    if any(t in k for t in ['chicken', 'pork', 'turkey', 'bacon', 'ham']):
        best = max(best, 1.4)
    # Seafood / Fish — 1.3
    if any(t in k for t in ['salmon', 'shrimp', 'tilapia', 'cod', 'tuna', 'fish', 'seafood']):
        best = max(best, 1.3)
    # Dairy / Eggs — 1.2
    if any(t in k for t in ['milk', 'cheese', 'butter', 'eggs', 'yogurt', 'cream']):
        best = max(best, 1.2)
    # Frozen / Canned — 1.1
    if any(t in k for t in ['frozen', 'canned']):
        best = max(best, 1.1)
    # Produce and everything else — 1.0 (default, no boost)
    if best == 1.0:
        print(f'  [scoring] No category match for {cut_key!r} — using default multiplier 1.0')
    return best

def score_deals(statcan, flipp, baselines=None, limit=10, min_pct=-15):
    """
    Read flipp_history.csv, find rows from the last 7 days,
    compare each price_per_kg to the StatCan or Flipp average,
    return sorted list of deals (limit controls how many to return).
    """
    # Build unified averages lookup: cut_key or statcan_key → avg
    # Override raw_unit for cut_keys that were historically mis-recorded
    # (CSV may still have old 'kg' values before the fix was deployed)
    # turkey_breast and pork_ham were removed from this set — neither has a StatCan or
    # retail_baseline package-based average (only the Flipp per-kg historical average),
    # so comparing raw_price directly against a per-kg avg produced a false ~50%-below
    # "deal" that was actually well above average (e.g. Sep 17: $14.99/300g bag = $49.97/kg
    # vs $30.32/kg avg — really +65% above average, not -50% below).
    PKG_OVERRIDES = {'shrimp', 'canned_tuna_170g', 'canned_salmon_213g'}

    # Cut keys to never surface in the digest — per-kg comparison doesn't make sense
    # for items sold in small fixed-weight packages or by-the-each, or too niche to feature
    DIGEST_EXCLUDE = {'cream_cheese', 'cucumber', 'tilapia', 'mango',
                      'beef_ground_regular', 'beef_ground_medium', 'beef_ground_lean',
                      'pork_side_ribs', 'broccoli', 'tortillas', 'pineapple', 'blueberries',
                      'chicken_drumsticks', 'bagels', 'salad_mix', 'coffee_ground_300g', 'spinach',
                      # english_muffins: chronically collected as part of bagel/bread/bun/snack-cake
                      # OR-combo ads where the weight applied is the OTHER product's, not the
                      # muffins' — wrong for 3+ consecutive weeks (Aug 27, Sep 3, Sep 17)
                      'english_muffins',
                      # turkey_breast: every week's candidates have been either the branded
                      # "PC Easy-Carve Turkey Breast Roast" (prepared/pre-formed product) or
                      # the plain "Fortinos Boneless Turkey Breast, 800g" which Craig flagged
                      # as not comparable — 2 consecutive weeks (Oct 1, Oct 8), no other source
                      'turkey_breast',
                      'peppers', 'olive_oil_1l'}

    # Map Flipp cut_keys to StatCan keys where names differ
    STATCAN_ALIASES = {
        # Package / unit items that don't follow the "per kilogram" pattern
        'canned_tuna_170g':   'Canned tuna, 170 grams',
        'canned_salmon_213g': 'Canned salmon, 213 grams',
        'shrimp':             'Shrimp, 300 grams',
        # Produce — per kg in StatCan ↔ snake_case Flipp key
        'sweet_potato':       'Sweet potatoes, per kilogram',
        'tomatoes':           'Tomatoes, per kilogram',
        'grapes':             'Grapes, per kilogram',
        # Meat & fish — per kg in StatCan
        'chicken_whole':      'Whole chicken, per kilogram',
        'chicken_breast':     'Chicken breasts, per kilogram',
        'chicken_thigh_bonein': 'Chicken thigh, per kilogram',
        'chicken_drumsticks': 'Chicken drumsticks, per kilogram',
        'salmon_fillet':      'Salmon, per kilogram',
        # Ground beef — StatCan has one combined entry; applies to regular/medium/lean
        'beef_ground_regular': 'Ground beef, per kilogram',
        'beef_ground_medium':  'Ground beef, per kilogram',
        'beef_ground_lean':    'Ground beef, per kilogram',
        'beef_sirloin':        'Beef top sirloin cuts, per kilogram',
        # StatCan doesn't split by bone status — these ride the same figure as
        # their bone-in/boneless sibling above, used only as a thin-history fallback
        'chicken_breast_bonein': 'Chicken breasts, per kilogram',
        'chicken_thigh_boneless': 'Chicken thigh, per kilogram',
    }

    averages = {}
    # Priority 3 (lowest): Flipp historical sale-price averages
    for key, v in flipp.items():
        if v.get('avg') and v.get('observations', 0) >= 4:
            averages[key] = {'avg': v['avg'], 'name': v['name'], 'source': 'flipp'}
    # Priority 2: StatCan official Ontario averages (available as fallback / package-unit source)
    for key, v in statcan.items():
        averages[key] = {'avg': v['avg'], 'name': key, 'source': 'statcan'}
    # Add aliases so Flipp cut_keys can match StatCan entries. We trust our own
    # 6-month Flipp historical average over StatCan's single snapshot whenever we
    # have a solid sample size for that cut_key — StatCan is a single external
    # number we don't control, while our own history is a real time series we
    # collect every week. StatCan only overrides when our own history is thin
    # (< FLIPP_TRUST_THRESHOLD observations), or for PKG_OVERRIDES cuts, where
    # Flipp's average is always computed per-kg but the comparison is done
    # per-package — Flipp's own average is in the wrong unit there regardless
    # of sample size, so StatCan (a genuine per-package figure) must be used.
    FLIPP_TRUST_THRESHOLD = 50
    for flipp_key, statcan_key in STATCAN_ALIASES.items():
        if statcan_key not in averages:
            continue
        flipp_obs = flipp.get(flipp_key, {}).get('observations', 0)
        has_solid_flipp_history = flipp_key in averages and flipp_obs >= FLIPP_TRUST_THRESHOLD
        if flipp_key in PKG_OVERRIDES or not has_solid_flipp_history:
            averages[flipp_key] = averages[statcan_key].copy()
        # else: keep the Flipp-historical average already set above (Priority 3)
    # Priority 1 (highest): manually-verified retail shelf prices
    if baselines:
        for key, v in baselines.items():
            if v.get('median_kg'):
                name = averages[key]['name'] if key in averages else v.get('name', key)
                averages[key] = {'avg': v['median_kg'], 'name': name, 'source': 'retail_baseline'}

    # StatCan display names
    DISPLAY = {
        "Beef stewing cuts, per kilogram": "Beef stewing cuts",
        "Beef striploin cuts, per kilogram": "Beef striploin steak",
        "Beef top sirloin cuts, per kilogram": "Beef top sirloin steak",
        "Beef rib cuts, per kilogram": "Beef rib cuts",
        "Ground beef, per kilogram": "Ground beef",
        "Pork loin cuts, per kilogram": "Pork loin cuts",
        "Pork rib cuts, per kilogram": "Pork rib cuts",
        "Pork shoulder cuts, per kilogram": "Pork shoulder cuts",
        "Whole chicken, per kilogram": "Whole chicken",
        "Chicken breasts, per kilogram": "Chicken breasts",
        "Chicken thigh, per kilogram": "Chicken thighs (bone-in)",
        "Chicken drumsticks, per kilogram": "Chicken drumsticks",
        "Salmon, per kilogram": "Salmon",
        "Bacon, 500 grams": "Bacon",
        "Butter, 454 grams": "Butter (454g)",
        "Block cheese, 500 grams": "Block cheese (500g)",
        "Eggs, 1 dozen": "Eggs (dozen)",
        "Canned tuna, 170 grams": "Canned tuna (170g)",
        "Canned salmon, 213 grams": "Canned salmon (213g)",
        "Milk, 4 litres": "Milk (4L)",
    }

    deals = []
    rejected = []  # items collected but not included — written to review page
    cutoff = WEEK_AGO.isoformat()

    if not os.path.exists(HISTORY_CSV):
        print("No flipp_history.csv found")
        return []

    with open(HISTORY_CSV, newline='') as f:
        for row in csv.DictReader(f):
            if row['date'] < cutoff:
                continue
            key = row['cut_key']
            if key not in averages:
                continue
            if key in DIGEST_EXCLUDE:
                continue
            # Skip known-bad item IDs (wrong species, mis-labelled units, etc.)
            # Mirrors BLACKLISTED_ITEM_IDS in collect_flipp_prices.py but applied
            # at scoring time so already-collected bad rows are also excluded.
            SCORER_ITEM_BLACKLIST = {
                '1000407057',  # Loblaws lamb leg: $5.99 labelled as /kg
                '1004049334',  # Sobeys pork shoulder blade collected under beef_blade_roast
                '1004068593',  # FreshCo salmon: $9.99/lb stored as /kg
                '1004033505',  # Chalo FreshCo same bad salmon item
                '1015476197',  # Loblaws PC Shrimp OR High Liner Salmon 400g — unit stored as /lb, actually $8/400g pkg
                '1015442208',  # Zehrs same OR-item combo deal
                # 1018675144 and 1018675141 covered by BLACKLISTED_FLYER_IDS entry for 7970271
                '1018860083',  # Sobeys stewing beef — wrong unit ($12.99 stored as /kg, actually /lb = $28.66/kg)
                '1018727779',  # Loblaws "PORK BACK RIBS" — pre-cooked frozen, not fresh
                '1018632604',  # Fortinos "PORK BACK RIBS" — pre-cooked frozen, not fresh
                '1020793873',  # Sobeys striploin — wrong unit ($12.88 stored as /kg, actually /lb = $28.4/kg)
                '1020794157',  # Sobeys inside round — wrong unit ($12.99 stored as /kg, actually /lb = $28.64/kg)
                '1020123944',  # Loblaws PC Fresh Whole Chicken Wings — flyer shows flat $14/pack, not $3.99/lb; no pack weight given
                '1019862333',  # Metro "PORK BACK RIBS OR PORK TENDERLOIN VALUE PACK" — OR-item
                '1019889356',  # Metro same OR-item (second collection)
                '1020179339',  # Food Basics "SWEET CORN OR RED ONIONS 3LB" — OR-item scored as cheap corn
                '1020225340',  # Fortinos "SWEET BI-COLOUR CORN OR VEGETABLE KEBOBS" — OR-item
                '1020127765',  # Loblaws same corn OR vegetable kebobs OR-item
                '1020862533',  # Sobeys salmon — wrong unit ($10.99 stored as /kg, actually /lb) + OR-item with trout
                '1022392159',  # Sobeys "I CAN'T BELIEVE IT'S NOT BUTTER!" — not real butter
                '1021348844',  # FreshCo pork chops — wrong unit ($4.49 stored as /kg, actually /lb)
                '1020950537',  # Chalo FreshCo pork chops — wrong unit ($4.49 stored as /kg, actually /lb)
                '1022033643',  # Fortinos "PORK BUTT CHOPS OR GROUND PORK" — OR-item scored as ground pork
                '1022042424',  # Loblaws same "PORK BUTT CHOPS OR GROUND PORK" OR-item
                '1024623414',  # FreshCo pork back ribs — $5.99 stored as /kg, actually /lb ($13.21/kg)
                '1024623403',  # FreshCo avocados 5pk OR Compliments Oranges — OR-item
                '1024729624',  # Metro avocados 5pk OR WANNABEEZ SWEET PEPPERS — OR-item
                '1025978545',  # Zehrs chicken thighs — displaying Loblaws entry instead (same price)
                '1025972655',  # Fortinos LEAN GROUND VEAL misfiled as veal_cutlets ($8.99/lb stored as /lb but wrong cut)
                '1025854801',  # Your Independent Grocer ground chicken — $9.00 stored as /kg, actually /lb ($19.84/kg)
                '1027044921',  # FreshCo chicken wings — $4.99 stored as /kg, actually /lb ($11.00/kg); item name confirms "11:00/kg"
                '1029076753',  # FreshCo pork chops (boneless) — $4.99 stored as /kg, actually /lb ($11.00/kg)
                '1029044805',  # Chalo FreshCo pork chops (boneless) — same bad entry
                '1030536892',  # RCSS "CHICKEN BREASTS" misfiled as chicken_breast_bonein
                '1030539096',  # RCSS "NONG SHIM SHRIMP CRACKERS" misfiled as shrimp
                '1030613812',  # Fortinos "MINA HALAL CHICKEN DRUMSTICKS OR THIGHS" — OR item as chicken_thigh_bonein
                '1030538190',  # RCSS "CATHEDRAL CITY CHEDDAR 200G" misfiled as cheese_block_500g (wrong size)
                '1030537086',  # RCSS "PC COCKTAIL SAUSAGE SMOKIES" misfiled as cheese_block_500g
                '1031157051',  # Sobeys "Golden Cherries" — package price treated as /lb (actually $3.99/170g)
                '1030599297',  # Fortinos "TALLOW & FRIES SWEET POTATO FRIES" — frozen fries misfiled as sweet_potato
                '1030600607',  # Fortinos Caribbean Sweet Potatoes $1.49/lb — unverifiable in flyer
                '1030703435',  # Loblaws "CHICKEN BREASTS" misfiled as chicken_breast_bonein — actually boneless skinless
                '1030739133',  # Zehrs "CHICKEN BREASTS" misfiled as chicken_breast_bonein — same Loblaw-family bad entry
                '1032106824',  # Food Basics bacon 375g OR Zabiha Halal — wrong size for 500g average
                '1031835009',  # YIG "CHICKEN BREASTS" misfiled as chicken_breast_bonein — confirmed boneless
                '1031957483',  # Zehrs chicken thighs — blacklisted to feature Loblaws (same price, GTA store)
                '1031965108',  # Zehrs lemons — blacklisted to feature Loblaws (same price, GTA store)
                '1032452654',  # Loblaws "PORK BUTT CHOP OR ROAST" — could not verify in flyer
                '1032100849',  # FreshCo "Bread 675g OR Sourdough English Muffins 6pk" — weight is bread's (675g), not muffins; inflates per-kg
                '1032457260',  # Chalo FreshCo same OR item
                '1033372371',  # FreshCo "Avocados 5pk OR Bagged Oranges 3lb" — recurring OR-item, unverifiable by Craig in-store; RCSS has a manual verified entry instead
                '1033372131',  # Chalo FreshCo same OR item
                '1033376454',  # RCSS "TETLEY ORANGE PEKOE TEA BAGS" misfiled as oranges_bag — "orange" keyword match, not actually oranges
                '1035825900',  # Fortinos "CLIC Vermicelli 500g OR Suraj Dahi Yogurt 750g" — recurring OR-item, weight/price is vermicelli's not yogurt's
                '1035595707',  # Metro "Local Fruit Baskets ... Blue Plum 2L ..." — 2L-basket raw_unit=defaulted_lb bug, $4.99/2L treated as $4.99/lb; Craig confirmed no $4.99/lb plums deal exists
                '1035729960',  # Loblaws "PC Club Pack OR Mina Halal Chicken Drumsticks or Thighs" — Craig couldn't find in his M5V3L9 flyer, likely select-locations Halal SKU
                '1035825396',  # Fortinos same Mina Halal combo item
                '1035559269',  # RCSS "CHICKEN BREASTS" (M5V3L9) — generic name with no bone-in/boneless qualifier matches both chicken_breast and chicken_breast_bonein keyword lists, showing as a duplicate; kept under chicken_breast (boneless), the more common default cut
                '1037323390',  # Loblaws "TruGourmet Korean Style Beef Short Ribs, BBQ Flavoured Pork OR Pork Belly Slices" — prepared/marinated combo product, not a plain fresh cut
                '1037452597',  # Metro "Fresh Skinless Chicken Breast" (flyer 8114858) — same generic-name duplicate bug as RCSS above, recurring under chicken_breast_bonein; kept under chicken_breast (boneless)
                '1038781680',  # Loblaws "TruGourmet Korean Style Beef Short Ribs, Pork Belly Slices OR BBQ Flavoured Pork" — same recurring prepared/marinated combo product as 1037323390, new item_id, same $12.00/kg
                '1039234615',  # Sobeys "Fresh Atlantic Salmon Roasts with Mediterranean-Style Stuffing" (N2L3G1) — prepared/stuffed product, not a plain fillet, and from the regional Waterloo flyer (not province-wide)
                '1038790190',  # Fortinos "Wonder Bread 675g, PC English Muffins Crumpets 6's OR Naan 180g" — priced using bread's 675g weight, not the muffins' actual (much smaller) package
                '1040199207',  # Food Basics "Polka Plums OR S&F Spread OR Cuétara Maria Cookies" — garbled 3-way OR-item mixing fruit, jam, and cookies; defaulted_lb unit-fallback bug
                '1038674933',  # RCSS "Marcangelo Pork Sausage, 250-500g" — Craig confirmed not in his flyer; last actually re-collected Sep 14, absent from Sep 17 fresh scrape despite Flipp's valid_to metadata (Oct 1) claiming it's still active — the promo appears to have ended in stores before Flipp's stated expiry
                '1040081249',  # Zehrs "Carrots or Yellow Onions 3lb" (N2L3G1) — regional Waterloo flyer, Craig confirmed not in his flyer
                '1042728958',  # Sobeys "Compliments Boneless Skinless Chicken Breasts" — raw_unit stored as plain 'kg' giving $5.99/kg, implausibly cheap; matches the known Sobeys wrong-unit pattern (almost certainly $5.99/lb = ~$13.21/kg)
                '1041513345',  # Food Basics "Mushrooms 454g Romaine Hearts 3pk" — two-product combo priced using the mushroom's weight, not the romaine's
                '1041661821',  # No Frills "Heluva Good! French Onion Sour Cream Dip, 680g" — dip, not sour cream; recurring misfiling
                '1041660815',  # No Frills "Farmer's Market Sweet Corn, Pkg of 5, PC Little Gems Mini Potatoes 680g" — combo priced using the potatoes' weight, not the corn's
                '1041512790',  # Food Basics "Cantaloupes, Avocadoes 5/6pk, Lemons 2lb" — 3-way combo, ambiguous weight assignment for avocados
                '1041753338',  # YIG "Inside Round Steak Family Size OR Roast" — same $17.61/kg promo as Loblaws (manual entry added, Craig verified it at Loblaws specifically); Loblaws' own listing was collected under the excluded K1A0A1 postal
                '1041664935',  # Zehrs "Inside Round Steak or Roast" — same $17.61/kg promo, same reason as YIG above
                '1043728859',  # RCSS "CHICKEN BREASTS" (chicken_breast_bonein, flyer 8163652) — recurring generic-name duplicate; kept under chicken_breast (boneless)
                '1043781957',  # No Frills "Romaine Hearts, Farmer's Market Red Onions 3lb Bag" — priced using the onion bag's weight, not the romaine's
                '1043803757',  # Fortinos "PC Easy-Carve Turkey Breast Roast, Butterball or Saha Boneless Turkey Roast" — branded pre-formed/frozen roast product, Craig flagged it's not a plain fresh cut
                '1043742970',  # Loblaws same Easy-Carve Roast item
                '1043806013',  # Fortinos "Tofurky Veggie Roast 737g OR Glazed Ham-Style Roast 539g" (pork_ham) — Tofurky is a vegetarian/vegan product, not real meat; "Glazed Ham-Style Roast" is also a prepared product, not comparable
                '1043741729',  # Loblaws "Fortinos Boneless Turkey Breast, 800g" — Craig flagged as not comparable
                '1043803453',  # Fortinos same item
                '1044029130',  # Metro "Boneless Strip Loin Steak Value Pack or Roast" — flyer image confirms "Cut from Australian Graded Beef" (Aussie Beef badge), Flipp's text never captured the origin; not comparable to our Canadian-sourced baseline
                '1044029636',  # Metro "Whole Beef Tenderloin" — same flyer, also confirmed "Cut from Australian Graded Beef"
                '1043743024',  # Loblaws "No Name Maraschino Cherries, 375mL OR Crisco Shortening, 454g" — jarred preserved cherries, not fresh; Craig confirmed. Also defaulted_lb bug
                '1043809757',  # Zehrs same Maraschino Cherries item
                '1047300884',  # Sobeys "Fresh Medium Ground Chuck Burgers, Family Size Boneless Beef Stewing Cubes or Boneless Cross Rib Pot Roast or Family Size Simmering Steak" (beef_blade_roast) — garbled 4-way combo, doesn't mention blade roast at all
                '1046641387',  # FreshCo "Boneless Pork Loin Thick Centre Cut Chops" — raw_unit stored as plain 'kg' giving $4.99/kg, far below every other store this week (all ~$6.59-12.10/kg); matches known wrong-unit pattern, almost certainly $4.99/lb
                '1046877772',  # No Frills "Heluva Good! Sour Cream Dip, 680g" — dip, not sour cream, recurring misfiling
                '1050204285',  # FreshCo "Angus Beef Top Sirloin Roast, Cut From Canada AA Beef or Higher" — raw_unit stored as plain 'kg' giving $13.49/kg, far below Metro's $19.82-24.23/kg (properly /lb-converted); matches known wrong-unit pattern
                '1050136127',  # No Frills "Extra Lean Ground Beef, 19.82 kg" — the "19.82" is the item's own embedded true $/kg (confirms $8.99 is actually /lb, not /kg as stored); same wrong-unit bug, just missed the embedded-price regex since there's no "/" before "kg"
                '1050242363',  # Metro "Veal Shoulder Chops" classified as veal_cutlets — shoulder chops are a different, cheaper cut than cutlets
                '1050136248',  # No Frills "Heluva Good! Sour Cream Dip, 680g" — same recurring dip misfiling, new item_id
                '1050152565',  # RCSS "Striploin Grilling Steak" (N2L3G1, Waterloo) — Craig confirmed not available in Toronto/GTA; the M5V3L9 entry at $23.99/kg is the real broadly-available price
                '1051155881',  # Zehrs "Striploin Grilling Steak" (N2L3G1, Waterloo) — same regional-only flyer/price as the RCSS N2L3G1 entry above, same exclusion reason
                '1046922534',  # YIG "High Liner Fish Sticks, Fillets, Burgers, Fish & Chips OR Shrimp" — frozen breaded seafood product, not real shrimp
                '1048127013',  # Loblaws "Romaine Hearts, 3's OR Farmers Market Oranges, 3 LB" — priced using the orange bag's weight, not the romaine's; same recurring combo pattern as Sep 24 and Oct 1
                '1048263106',  # Food Basics "Fresh Skinless Chicken Breast Family Pack" — Craig confirmed this is actually bone-in; "skinless" isn't the same as "boneless", misclassified into chicken_breast (boneless)
                '1045388581',  # FreshCo "Raspberries 170g OR Red Cherry Tomatoes 340g" — keyword contamination, not actual cherries at all
                '1045417601',  # Fortinos "Tofurky Veggie Roast 737g OR Glazed Ham-Style Roast 539g" (pork_ham) — same recurring item as last week, new item_id
                '1045327701',  # Loblaws "Fortinos Boneless Turkey Breast, 800g" — Craig flagged as not comparable last week, same item recurring
                '1045328195',  # Loblaws "PC Easy-Carve Turkey Breast Roast, Butterball or Saha" — same recurring branded roast product as last week
                '1045416255',  # Fortinos "Fortinos Boneless Turkey Breast, 800g" — same item as 1045327701, Craig flagged as not comparable
                '1045416382',  # Fortinos "PC Easy-Carve Turkey Breast Roast, Butterball or Saha" — same recurring branded roast product
                '1045368325',  # No Frills "Khaas Halal or Parmalat Dahi Yogurt, 750g" — Craig couldn't find the Parmalat side in his flyer
                '1052406711',  # RCSS "Sirloin Tip Roast, Steak or Stew Beef" — raw_unit stored as plain 'kg' giving $7.99/kg, roughly half Metro's $17.61/kg for a comparable stewing-beef cut from the same week; matches known wrong-unit pattern
                '1052406627',  # RCSS "Fresh Atlantic Salmon Fillets" — raw_unit stored as plain 'kg' giving $9.98/kg; Food Basics has the identical $9.98 price correctly /lb-converted to $22.00/kg same week, confirming the unit error
                '1052406725',  # RCSS "Pork Tenderloin, 2 Pack" — raw_unit stored as plain 'kg' giving $2.99/kg, implausibly low for tenderloin; same flyer (8214702) and same wrong-unit bug as the two items above
                '1051518267',  # Fortinos "Fresh Atlantic Salmon Fillet" — raw_unit stored as plain 'kg' giving $14.99/kg; Craig confirmed the flyer price is $14.99/lb (≈$33.05/kg, matching Loblaws' identical $14.99/lb entry same week)
                '1051592306',  # Walmart "Lao Gan Ma chili sauce with black beans, 280g" — keyword contamination on "black beans", not canned beans; Craig confirmed it's a chili crisp/sauce
                '1052030268',  # Metro "Wild Wonders or Sweet Cherry Tomatoes, Mini Cucumbers or Red Onions" — keyword contamination on "cherry", Craig confirmed it's cherry tomatoes not cherries
                '1052956655',  # FreshCo "Angus Beef Boneless Top Sirloin Steaks" — raw_unit stored as plain 'kg' giving $13.99/kg; Sobeys has the same cut at $33.05/kg ($14.99/lb) same week, confirming the unit error
                '1052954721',  # Chalo FreshCo — same item, same wrong-unit bug, separate item_id
                '1053056943',  # Metro "The Keg Prime Rib Beef Burg 908g-1.02kg OR Pork Back Rib 700g" — OR-combo mismatching two unrelated products (beef burgers vs. pork ribs) at one blended price
                '1052956832',  # FreshCo "Fresh Bone-In Pork Loin Centre Chops" — raw_unit stored as plain 'kg' giving $4.49/kg; Craig confirmed the flyer price is $4.49/lb. Same flyer (8222380) as the top sirloin wrong-unit bug above — a flyer-wide unit error
                '1052954827',  # Chalo FreshCo — same item, same flyer-wide wrong-unit bug, separate item_id
                '1052892360',  # RCSS "Halal Chicken Breast" filed as chicken_breast_bonein — identical name/price/item to RCSS's own boneless listing (1052892605); no bone-in signal in the text, Craig confirmed no bone-in product exists at RCSS here
                '1052884416',  # Loblaws "Chicken Breasts" filed as chicken_breast_bonein — same literal item_id as its own boneless listing; generic unqualified name, not actually bone-in
                '1052871595',  # Zehrs "Chicken Breasts" — same duplication issue as the Loblaws item above
            }
            if row.get('item_id', '') in SCORER_ITEM_BLACKLIST:
                continue

            # Skip regional flyers that don't represent province-wide Ontario pricing.
            # Metro's Ottawa/bilingual flyer (7888328) serves K1A0A1 with Quebec-region
            # pricing — deals there are not available at Ontario Metro stores broadly.
            BLACKLISTED_FLYER_IDS = {
                '7888328',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Apr 24)
                '7903490',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Apr 30)
                '7911858',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of May 7)
                '7912968',  # No Frills regional flyer — K1A0A1 only, not province-wide (week of May 7)
                '7924290',  # Zehrs regional flyer — N2L3G1 only, not province-wide (week of May 14)
                '7921219',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of May 21)
                '7934713',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of May 21)
                '7945553',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of May 28)
                '7951085',  # IGA K1A0A1 flyer — Quebec chain, not Ontario (week of May 28)
                '7962329',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Jun 4)
                '7964175',  # IGA K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 4)
                '7964249',  # Maxi K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 4)
                '7970271',  # Sobeys flyer — systematic wrong-unit items (OR-items, /lb stored as /kg) (week of Jun 11)
                '7972867',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Jun 11)
                '7974554',  # Maxi K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 11)
                '7981264',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Jun 18)
                '7981434',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Jun 18)
                '7981913',  # No Frills K1A0A1 flyer — not available in GTA (week of Jun 18)
                '7985219',  # IGA K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 18)
                '7982891',  # Maxi K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 18)
                '7988635',  # Metro Ottawa/bilingual regional flyer — Quebec pricing (week of Jun 25)
                '7994337',  # Maxi K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 25)
                '7999851',  # IGA K1A0A1 flyer — Quebec chain, not Ontario (week of Jun 25)
                '8105283',  # No Frills regional flyer — N2L3G1 (Waterloo/Kitchener), Craig confirmed chicken breast deal not in his Toronto-area flyer (week of Aug 27)
            }
            if row.get('flyer_id', '') in BLACKLISTED_FLYER_IDS:
                continue

            # Skip K1A0A1 (Ottawa federal postal code) entries from the digest ranking.
            # This catches regional flyers (Metro bilingual, No Frills Ottawa, IGA, Maxi)
            # that aren't available to most Ontario shoppers. Data is still written to
            # flipp_history.csv so it contributes to 8-week price averages.
            if row.get('postal_code', '') == 'K1A0A1':
                continue

            # Per-cut item name reject: catch wrong cuts collected under a key
            # (e.g. sirloin tip ≠ top sirloin — different cut, different price point)
            SCORER_CUT_REJECTS = {
                'beef_sirloin': {'sirloin tip', 'tip roast', 'tip steak', 'pork', 'porc'},
                'veal_cutlets': {'trio', 'ground beef', 'ground pork', 'ground veal', 'lean ground', 'veal shank', 'veal loin', 'veal rib'},
                'chicken_breast': {'split', 'halves'},  # split/half breasts are bone-in, not boneless
                'chicken_wings': {'buffalo', 'cajun', 'no name'},  # marinated/breaded/bagged convenience products, not plain fresh wings — matches retail_baselines.json's own stated scope ("Excludes frozen bags and pre-marinated/breaded products"); "No Name ... 1.8 KG" also has a separate bug where the bag total price is stored directly as the per-kg price
                'cantaloupe': {'oranges'},  # "Cantaloupe or Farmer's Market Oranges, 3 LB Bag" — bag-format promo is really the oranges deal; cantaloupe isn't sold in 3lb bags, same priced-by-the-other-item's-weight pattern as the Sep/Oct romaine-vs-oranges combo
                'canned_beans': {'lao gan ma', 'chili sauce'},  # recurring misfiling (3rd occurrence) — chili sauce/condiment, not canned beans
            }
            item_lower = row.get('item_name', '').lower()
            if any(phrase in item_lower for phrase in SCORER_CUT_REJECTS.get(key, set())):
                continue
            try:
                # For pkg items that were mis-recorded as kg, use raw_price
                if key in PKG_OVERRIDES:
                    price = float(row['raw_price'])
                else:
                    price = float(row['price_per_kg'])
            except ValueError:
                continue

            avg    = averages[key]['avg']
            pct    = ((price - avg) / avg) * 100
            name   = DISPLAY.get(averages[key]['name'], row['cut_name'])
            store  = row['store']
            source = averages[key]['source']

            # Sanity check 0a — skip stores not broadly available across Ontario
            # Use exact startswith/equality checks to avoid 'chalo freshco' matching 'freshco'
            ONTARIO_STORES = [
                'no frills', 'food basics', 'walmart', 'loblaws', 'metro',
                'sobeys', 'freshco', 'real canadian superstore', 'fortinos',
                'zehrs', 'your independent grocer', 'giant tiger', 'superstore',
                'independent grocer', 'valumart', 'valu-mart',
            ]
            EXCLUDED_STORES = ['chalo freshco', 't&t', 'iga', 'provigo', 'maxi', 'marche']
            store_lower = store.lower().strip()
            is_excluded = any(store_lower.startswith(ex) for ex in EXCLUDED_STORES)
            is_allowed  = any(store_lower == ok or store_lower.startswith(ok) for ok in ONTARIO_STORES)
            if is_excluded or not is_allowed:
                print(f"  Skipping {row['cut_name']} @ {store}: store not broadly available in Ontario")
                continue

            # Sanity check 0b — skip deli/processed/pre-cooked/frozen branded products
            # These are not basic groceries and contaminate price averages
            item_name_lower = row.get('item_name', '').lower()
            DELI_KEYWORDS = ['becel', 'plant butter', 'vegan butter',
                             'cooked', 'sliced', 'deli', 'artisan', 'cured', 'smoked',
                             'lunch meat', 'lunchmeat', 'bologna', 'salami', 'prosciutto',
                             'pepperoni', 'pastrami', 'corned beef', 'roast beef deli',
                             'schneiders', 'maple leaf deli', 'butterball deli',
                             'flamingo', 'poitrine de dinde', 'great value tuna',
                             'seaquest',
                             'canned', 'chunk light', 'flaked',
                             # Pre-cooked / restaurant-branded / frozen processed
                             'irresistible', 'swiss chalet', "montana's", 'plaisirs gastronomiques',
                             "pinty's", 'repas', 'meal',
                             'rotisserie', 'breaded', 'marinated', 'seasoned', 'stuffed',
                             'pre-cooked', 'fully cooked', 'ready to cook', 'ready-to-cook',
                             'frozen', 'heat and serve', 'microwave']
            if any(kw in item_name_lower for kw in DELI_KEYWORDS):
                print(f"  Skipping {row['cut_name']} @ {row['store']}: deli/processed product")
                rejected.append({'reason_key': 'processed', 'cut_name': row['cut_name'],
                                 'item_name': row.get('item_name', ''), 'store': store,
                                 'price': price, 'avg': avg, 'pct': round(pct, 1), 'source': source,
                                 'note': 'deli / processed / branded'})
                continue

            # Skip frozen salmon/fish — StatCan tracks fresh fillets, not frozen bags
            SALMON_KEYS = {'salmon_fillet', 'salmon_whole', 'tilapia', 'cod', 'tuna_steak'}
            if key in SALMON_KEYS and 'frozen' in item_name_lower:
                print(f"  Skipping {row['cut_name']} @ {row['store']}: frozen seafood excluded")
                rejected.append({'reason_key': 'processed', 'cut_name': row['cut_name'],
                                 'item_name': row.get('item_name', ''), 'store': store,
                                 'price': price, 'avg': avg, 'pct': round(pct, 1), 'source': source,
                                 'note': 'frozen seafood excluded'})
                continue

            # Sanity check 1 — realistic price range for this type of product
            lo, hi = realistic_range(key)
            if not (lo <= price <= hi):
                print(f"  Skipping {row['cut_name']} @ {row['store']}: ${price:.2f}/kg outside realistic range ${lo}-${hi}/kg")
                rejected.append({'reason_key': 'range', 'cut_name': row['cut_name'],
                                 'item_name': row.get('item_name', ''), 'store': store,
                                 'price': price, 'avg': avg, 'pct': round(pct, 1), 'source': source,
                                 'note': f'${price:.2f}/kg outside range ${lo}\u2013${hi}/kg'})
                continue

            # Sanity check 2 — if more than 65% below average, flag it
            # (could be a unit mismatch — e.g. price per 100g read as per kg)
            if pct < -82:
                print(f"  Skipping {row['cut_name']} @ {row['store']}: ${price:.2f}/kg is {pct:.1f}% below avg — likely bad data")
                rejected.append({'reason_key': 'bad_data', 'cut_name': row['cut_name'],
                                 'item_name': row.get('item_name', ''), 'store': store,
                                 'price': price, 'avg': avg, 'pct': round(pct, 1), 'source': source,
                                 'note': f'{pct:.0f}% below avg — possible unit mismatch'})
                continue

            # Only include genuine deals (15%+ below average, unless a lower
            # bar was explicitly requested to backfill a thin week)
            if pct < min_pct:
                cat_mult     = get_category_multiplier(key)
                dollar_impact = math.log(max(avg, 1))
                w_score      = abs(pct) * cat_mult * dollar_impact
                deals.append({
                    'key':       key,
                    'name':      name,
                    'store':     store,
                    'item_name': row.get('item_name', '').strip().title(),
                    'price':     price,
                    'avg':       avg,
                    'pct':       pct,
                    'source':    source,
                    'date':      row['date'],
                    'valid_to':  row.get('valid_to', ''),
                    'raw_unit':  'pkg' if key in PKG_OVERRIDES else row.get('raw_unit', ''),
                    'raw_price': row.get('raw_price', ''),
                    'postal_code': row.get('postal_code', ''),
                    '_item_id':  row.get('item_id', ''),  # for cross-cut dedup
                    'flipp_url': make_flipp_url(
                                      row.get('item_id', ''),
                                      row.get('store', ''),
                                      row.get('postal_code', ''),
                                      row.get('valid_from', ''),
                                      row.get('valid_to', ''),
                                      row.get('flyer_id', ''),
                                  ),
                    'retailer_url':       row.get('retailer_url', ''),
                    'weighted_score':     round(w_score, 2),
                    'category_multiplier': cat_mult,
                    'raw_pct_below_average': round(abs(pct), 1),
                })
            elif pct < 0:
                # Close miss — passed all filters but not quite 15% below avg
                rejected.append({'reason_key': 'close_miss', 'cut_name': row['cut_name'],
                                 'item_name': row.get('item_name', ''), 'store': store,
                                 'price': price, 'avg': avg, 'pct': round(pct, 1), 'source': source,
                                 'note': f'only {pct:.1f}% below avg (need −15%)'})

    # Dedupe: keep best price per cut, and also dedupe by item_id so
    # the same physical product can't appear twice under different cut keys.
    # Apply expiry filter FIRST so an expired cheap price from last week
    # can't crowd out a valid deal from this week.
    import datetime, zoneinfo
    try:
        _eastern = zoneinfo.ZoneInfo('America/Toronto')
        today_str = datetime.datetime.now(_eastern).date().isoformat()
    except Exception:
        _eastern = None
        today_str = datetime.date.today().isoformat()

    def _eastern_date(vt_str):
        """Convert a valid_to ISO string to Eastern date string (YYYY-MM-DD).
        Flipp stores valid_to as UTC (e.g. 2026-04-02T03:59:59+00:00 = Apr 1 11:59PM Eastern).
        We must convert to Eastern before comparing, or expired deals slip through.
        """
        if not vt_str:
            return ''
        try:
            dt = datetime.datetime.fromisoformat(vt_str)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            if _eastern:
                return dt.astimezone(_eastern).date().isoformat()
        except Exception:
            pass
        return vt_str[:10]  # fallback: truncate

    best = {}
    all_by_cut = {}   # cut_key → list of all valid deals (for price-match info)
    seen_item_ids = set()
    # When two stores tie on price, prefer the discount banner — a shopper visiting
    # that store for this one item also pays less on the rest of their basket, so
    # it's the more useful recommendation even at an identical unit price.
    STORE_TIER = {
        'Real Canadian Superstore': 0, 'No Frills': 0, 'FreshCo': 0, 'Chalo FreshCo': 0,
        'Food Basics': 0, 'Walmart': 0, 'Giant Tiger': 0, 'Independent City Market': 0,
    }
    for d in sorted(deals, key=lambda x: x['pct']):  # best deal wins on item_id collision
        # Skip expired items before building the best-per-cut dict
        vt = _eastern_date(d.get('valid_to') or '')
        if vt and vt < today_str:
            print(f"  [filter] {d['name']} @ {d['store']}: expired valid_to={repr(d.get('valid_to','')[:25])}")
            continue
        raw_iid = d.get('_item_id', '')
        if raw_iid and raw_iid in seen_item_ids:
            continue
        if raw_iid:
            seen_item_ids.add(raw_iid)
        # Track all valid deals per cut for price-match display
        all_by_cut.setdefault(d['key'], []).append(d)
        if d['key'] not in best or d['pct'] < best[d['key']]['pct']:
            best[d['key']] = d
        elif d['pct'] == best[d['key']]['pct'] and STORE_TIER.get(d['store'], 1) < STORE_TIER.get(best[d['key']]['store'], 1):
            best[d['key']] = d

    print(f"  [filter] today_str={today_str}")
    for d in best.values():
        vt = _eastern_date(d.get('valid_to') or '')
        print(f"  [filter] {d['name']} @ {d['store']}: valid_to={repr(vt)}")

    active = list(best.values())

    print(f"  [filter] {len(best)} candidates → {len(active)} after expiry filter")

    # Rank by weighted score (descending) — highest weighted_score = best deal
    # Dedupe by display name so readers don't see e.g. "Ground beef" twice
    _sorted = sorted(active, key=lambda x: x['weighted_score'], reverse=True)
    seen_names = set()
    ranked = []
    for d in _sorted:
        if d['name'] in seen_names:
            continue
        seen_names.add(d['name'])
        ranked.append(d)
        if len(ranked) >= limit:
            break

    # ── Manual editorial overrides (data/digest_overrides.json) ──────────────
    # force_exclude: remove named cut_keys from the ranked list this week
    # force_include: insert named cut_keys from active deals at the end of the list
    # force_positions: place specific cut_keys at exact positions (1-indexed)
    # Edit the JSON file each week — no code changes needed.
    OVERRIDES_FILE = os.path.join(DATA_DIR, 'digest_overrides.json')
    _ov = {}
    if os.path.exists(OVERRIDES_FILE):
        with open(OVERRIDES_FILE) as _f:
            _ov = json.load(_f)
        _excludes = set(_ov.get('force_exclude', []))
        _includes = _ov.get('force_include', [])
        _positions = _ov.get('force_positions', {})
        if _excludes:
            ranked = [d for d in ranked if d['key'] not in _excludes]
            print(f"  [overrides] Excluded: {_excludes}")
        # Auto-include any force_positioned keys not already in ranked
        for cut_key in _positions.values():
            if not any(d['key'] == cut_key for d in ranked):
                _includes = list(_includes) + [cut_key]
        for _inc_key in _includes:
            if any(d['key'] == _inc_key for d in ranked):
                continue
            _inc_deal = next((d for d in sorted(active, key=lambda x: x['weighted_score'], reverse=True)
                              if d['key'] == _inc_key), None)
            if _inc_deal:
                ranked.append(_inc_deal)
                print(f"  [overrides] Force-included: {_inc_deal['name']} @ {_inc_deal['store']}")
        # Backfill: if excludes removed items, pull more from active to maintain limit
        if _excludes and len(ranked) < limit:
            _ranked_keys = {d['key'] for d in ranked}
            for d in _sorted:
                if d['key'] in _ranked_keys or d['key'] in _excludes or d['key'] in DIGEST_EXCLUDE:
                    continue
                if d['name'] in seen_names:
                    continue
                seen_names.add(d['name'])
                ranked.append(d)
                _ranked_keys.add(d['key'])
                print(f"  [overrides] Backfilled: {d['name']} @ {d['store']}")
                if len(ranked) >= limit:
                    break
        if _positions:
            # Build the final order in one pass instead of repositioning items one at
            # a time: sequential remove+insert cascades and corrupts the order once
            # more than one position is pinned at a time, since each move shifts the
            # indices every later move depends on.
            slots = {}
            for pos_str, cut_key in _positions.items():
                pos = int(pos_str) - 1
                item = next((d for d in ranked if d['key'] == cut_key), None)
                if item and 0 <= pos < len(ranked):
                    slots[pos] = item
            if slots:
                remaining = [d for d in ranked if d not in slots.values()]
                new_ranked = []
                for i in range(len(ranked)):
                    if i in slots:
                        new_ranked.append(slots[i])
                    else:
                        new_ranked.append(remaining.pop(0))
                ranked = new_ranked
                for pos in sorted(slots):
                    print(f"  [overrides] Positioned: {slots[pos]['name']} at #{pos + 1}")
        _force_names = _ov.get('force_names', {})
        for d in ranked:
            if d['key'] in _force_names:
                d['name'] = _force_names[d['key']]
                d['item_name'] = _force_names[d['key']]
                print(f"  [overrides] Renamed: {d['key']} → {d['name']}")
        _origin_tags = _ov.get('origin_tags', {})
        for d in ranked:
            if d['key'] in _origin_tags:
                d['origin_tag'] = _origin_tags[d['key']]
                print(f"  [overrides] Origin-tagged: {d['key']} → {_origin_tags[d['key']]}")

    print("\nDeal ranking (weighted):")
    for i, d in enumerate(ranked, 1):
        # Attach price-match info: other stores with same cut this week
        others = all_by_cut.get(d['key'], [])
        pm = []
        seen_stores = {d['store'].lower()}
        for o in sorted(others, key=lambda x: x['price']):
            s_lower = o['store'].lower()
            if s_lower in seen_stores:
                continue
            seen_stores.add(s_lower)
            pm.append({'store': o['store'], 'price': o['price'], 'raw_unit': o.get('raw_unit', ''), 'raw_price': o.get('raw_price', '')})
        d['price_match'] = pm

        print(f"  {i}. {d['name']} — {d['raw_pct_below_average']:.0f}% below avg "
              f"— weighted score: {d['weighted_score']:.1f} "
              f"(multiplier: {d['category_multiplier']})"
              f"{' · PM: ' + ', '.join(p['store'] for p in pm) if pm else ''}")

    # ── 8-week low badge ──────────────────────────────────────────────────────
    # For each ranked deal, check if this week's price is the lowest in 8 weeks.
    # Requires at least 2 distinct collection dates in history to show the badge.
    _8wk_cutoff = (datetime.date.fromisoformat(today_str) - datetime.timedelta(weeks=8)).isoformat()
    _hist_min   = {}   # cut_key → (min_price, num_distinct_dates)
    _hist_dates = {}   # cut_key → set of date strings
    SCORER_ITEM_BLACKLIST_8WK = {
        '1000407057', '1004049334', '1004068593', '1004033505',
    }
    BLACKLISTED_FLYER_IDS_8WK = {
        '7888328', '7903490', '7911858', '7912968', '7924290', '7921219', '7934713',
        '7945553', '7951085', '7962329', '7964175', '7964249',
        '7970271', '7972867', '7974554', '7981264', '7981434',
        '7981913', '7985219', '7982891', '7988635', '7994337', '7999851',
    }
    SCORER_CUT_REJECTS_8WK = {
        'beef_sirloin': {'sirloin tip', 'tip roast', 'tip steak', 'pork', 'porc'},
    }
    ranked_keys = {d['key'] for d in ranked}
    with open(HISTORY_CSV, newline='') as _hf:
        for _hr in csv.DictReader(_hf):
            if _hr['date'] < _8wk_cutoff or _hr['date'] >= today_str:
                continue
            _hk = _hr['cut_key']
            if _hk not in ranked_keys:
                continue
            if _hr.get('item_id', '') in SCORER_ITEM_BLACKLIST_8WK:
                continue
            if _hr.get('flyer_id', '') in BLACKLISTED_FLYER_IDS_8WK:
                continue
            _item_lower = _hr.get('item_name', '').lower()
            if any(p in _item_lower for p in SCORER_CUT_REJECTS_8WK.get(_hk, set())):
                continue
            try:
                _hp = float(_hr['raw_price']) if _hk in PKG_OVERRIDES else float(_hr['price_per_kg'])
            except ValueError:
                continue
            if _hk not in _hist_min or _hp < _hist_min[_hk]:
                _hist_min[_hk] = _hp
            _hist_dates.setdefault(_hk, set()).add(_hr['date'])

    for d in ranked:
        _hmin = _hist_min.get(d['key'])
        _ndates = len(_hist_dates.get(d['key'], set()))
        d['lowest_8wk'] = bool(_hmin is not None and _ndates >= 2 and d['price'] <= _hmin)

    return ranked, rejected

# ── Emoji for product categories ──────────────────────────────────────────────
def format_valid_to(valid_to):
    if not valid_to:
        return ''
    try:
        # Flipp stores valid_to as UTC end-of-day (e.g. 2026-04-02T03:59:59+00:00)
        # which is 11:59 PM Eastern on April 1 — so subtract 1 day to get the true last day.
        d = valid_to[:10]  # grab just the date part
        from datetime import datetime, timedelta
        dt = datetime.strptime(d, '%Y-%m-%d') - timedelta(days=1)
        return 'Ends ' + dt.strftime('%b %-d')
    except Exception:
        return ''

def emoji_for(name):
    n = name.lower()
    if any(w in n for w in ['beef','steak','brisket','striploin','sirloin','flank','rib','stewing','ground beef','lamb']): return '🥩'
    if any(w in n for w in ['chicken','turkey','poultry','wing','drumstick','thigh']): return '🍗'
    if any(w in n for w in ['pork','bacon','ham','ribs','belly']): return '🥓'
    if any(w in n for w in ['salmon','fish','shrimp','tuna','seafood','cod','tilapia']): return '🐟'
    if any(w in n for w in ['milk','butter','cheese','egg','cream','yogurt','cottage']): return '🥛'
    if any(w in n for w in ['sweet potato','yam']): return '🍠'
    if any(w in n for w in ['potato',]): return '🥔'
    if any(w in n for w in ['pineapple',]): return '🍍'
    if any(w in n for w in ['apple',]): return '🍎'
    if any(w in n for w in ['banana',]): return '🍌'
    if any(w in n for w in ['orange',]): return '🍊'
    if any(w in n for w in ['grape',]): return '🍇'
    if any(w in n for w in ['strawberr',]): return '🍓'
    if any(w in n for w in ['blueberr',]): return '🫐'
    if any(w in n for w in ['watermelon',]): return '🍉'
    if any(w in n for w in ['avocado',]): return '🥑'
    if any(w in n for w in ['mango',]): return '🥭'
    if any(w in n for w in ['lemon',]): return '🍋'
    if any(w in n for w in ['lime',]): return '🍋'
    if any(w in n for w in ['tomato',]): return '🍅'
    if any(w in n for w in ['pepper',]): return '🫑'
    if any(w in n for w in ['corn',]): return '🌽'
    if any(w in n for w in ['carrot',]): return '🥕'
    if any(w in n for w in ['broccoli',]): return '🥦'
    if any(w in n for w in ['cauliflower',]): return '🥦'
    if any(w in n for w in ['mushroom',]): return '🍄'
    if any(w in n for w in ['onion',]): return '🧅'
    if any(w in n for w in ['lettuce','spinach','salad','romaine']): return '🥬'
    if any(w in n for w in ['asparagus',]): return '🌿'
    if any(w in n for w in ['zucchini','cucumber','celery']): return '🥒'
    if any(w in n for w in ['bread','bagel','muffin','tortilla']): return '🍞'
    if any(w in n for w in ['pasta','rice','noodle']): return '🍝'
    if any(w in n for w in ['oil',]): return '🫙'
    if any(w in n for w in ['bean','lentil']): return '🫘'
    if any(w in n for w in ['peanut butter',]): return '🥜'
    return '🛒'

# ── Verdict label ─────────────────────────────────────────────────────────────
def verdict(pct):
    if pct < -20: return ('Great deal', '#0A7A3E', '✓✓')
    if pct < -15:  return ('Good deal',  '#0A6060', '✓')
    return ('Fair', '#8A5A00', '~')

# ── Build HTML email ──────────────────────────────────────────────────────────
# Store-brand keywords that can't be price matched at other stores
STORE_BRAND_KEYWORDS = {
    'pc ':        'PC store brand',
    'president\'s choice': 'PC store brand',
    'no name':    'No Name store brand',
    'great value':'Walmart store brand',
    'life smart': 'Metro store brand',
    'selection ': 'Metro store brand',
    'irresistibles': 'Metro store brand',
    'compliments':'Sobeys store brand',
    'farmer\'s market': 'store brand',
}

# Stores that accept price matching from competitors' flyers
PRICE_MATCH_STORES = {'no frills', 'real canadian superstore', 'freshco', 'giant tiger'}

def _detect_store_brand(item_name):
    """Return store brand label if item is a store brand, else None."""
    name_lower = (item_name or '').lower()
    for kw, label in STORE_BRAND_KEYWORDS.items():
        if kw in name_lower:
            return label
    return None

def _price_match_html(deal, dark=False):
    """Build a price-match or store-brand line for a deal."""
    item_name = deal.get('item_name', '')
    brand = _detect_store_brand(item_name)
    if brand:
        if dark:
            return (f'<div style="font-size:14px;color:rgba(255,255,255,0.35);font-family:monospace;margin-top:10px">'
                    f'✗ {brand} — no price matching</div>')
        else:
            return (f'<div style="font-size:14px;color:#A09A90;font-family:monospace;margin-top:8px">'
                    f'✗ {brand} — no price matching</div>')

    # Build list of stores where this can be price matched
    deal_store = deal['store'].lower().strip()
    pm_stores = set()
    # Add stores from our price-match data (other stores with same cut this week)
    for pm in deal.get('price_match', []):
        pm_stores.add(pm['store'])
    # Always suggest the major price-match stores even if we don't have their flyer data
    for s_name, s_lower in [('No Frills', 'no frills'), ('Real Canadian Superstore', 'real canadian superstore'),
                             ('FreshCo', 'freshco'), ('Giant Tiger', 'giant tiger')]:
        if s_lower != deal_store and s_lower not in {s.lower() for s in pm_stores}:
            pm_stores.add(s_name)
    # Remove the deal's own store and non-price-match stores
    pm_stores = {s for s in pm_stores if s.lower() != deal_store}
    # Only keep known price-match-friendly stores
    pm_display = [s for s in sorted(pm_stores) if s.lower() in PRICE_MATCH_STORES]

    if not pm_display:
        return ''
    if len(pm_display) == 1:
        stores_text = pm_display[0]
    elif len(pm_display) == 2:
        stores_text = f'{pm_display[0]} or {pm_display[1]}'
    else:
        stores_text = ', '.join(pm_display[:-1]) + ', or ' + pm_display[-1]

    if dark:
        return (f'<div style="font-size:14px;color:#5DCAA5;font-family:monospace;margin-top:10px">'
                f'✓ Match at {stores_text}</div>')
    else:
        return (f'<div style="font-size:14px;color:#0A7A3E;font-family:monospace;margin-top:8px">'
                f'✓ Match at {stores_text}</div>')

def build_email_html(deals, period, show_verify=False, paid=False):
    week_str = TODAY.strftime('%B %d, %Y')

    best = deals[0] if deals else None
    if paid:
        subject  = f"Top 20: {best['name']} is {abs(best['pct']):.0f}% below average" if best else f"Top 20 Ontario grocery deals — {week_str}"
        headline = 'The Top 20 best Ontario<br>grocery deals this week'
    else:
        subject  = f"This week: {best['name']} is {abs(best['pct']):.0f}% below average" if best else f"This week's Ontario grocery deals — {week_str}"
        headline = "This week's best<br>Ontario grocery deals"

    teaser_row = '' if paid else (
        '<tr><td style="padding:6px 16px 10px;text-align:center;border-bottom:1px solid #E8E6DF">'
        f'<div style="font-size:13px;color:#8A8680;font-family:monospace;">Paid subscribers are seeing 10 more deals this week. <a href="{STRIPE_LINK}" style="color:#0A7A3E;font-weight:600;text-decoration:none;">Upgrade here →</a></div>'
        '</td></tr>'
    )

    upgrade_block = '' if paid else (
        '<tr><td style="padding:16px 18px 8px"><table width="100%" cellpadding="0" cellspacing="0" style="background:#a9e8c6;border-radius:10px">'
        '<tr><td style="padding:16px 18px"><div style="font-size:15px;font-weight:700;color:#0D0D0D;margin-bottom:8px">'
        '⭐ Get 10 more deals like this for $2.99/month'
        '</div>'
        '<div style="font-size:15px;color:#0D0D0D;line-height:1.6">'
        'Paid subscribers get all 20 deals every Thursday. One extra deal acted on pays for months of subscription. It also helps keep the project alive.'
        '</div>'
        '<div style="font-size:15px;color:#0D0D0D;font-weight:700;margin-top:12px">'
        f'<a href="{STRIPE_LINK}" style="color:#0D0D0D;text-decoration:underline;text-underline-offset:2px;">Upgrade to 20 deals a week →</a>'
        '</div>'
        '<div style="font-size:13px;color:#0D0D0D;opacity:0.6;margin-top:6px">$2.99/month · Cancel any time</div>'
        '</td></tr></table></td></tr>'
    )

    midlist_cta = '' if paid else (
        '<tr><td style="padding:10px 18px;text-align:center;border-top:1px solid #E8E6DF;border-bottom:1px solid #E8E6DF;background:#FAFAF7">'
        f'<div style="font-size:13px;color:#4A4740;">Enjoying this? <a href="{STRIPE_LINK}" style="color:#0A7A3E;font-weight:600;text-decoration:none;">Get 10 more deals for $2.99/month →</a></div>'
        '</td></tr>'
    )

    deal_rows = ''
    for i, d in enumerate(deals):
        label, color, check = verdict(d['pct'])
        em = emoji_for(d['name'])
        _iname = (d.get('item_name') or '')
        # For combo OR items, pick the part most relevant to this deal's cut name.
        # Score by precision: fraction of each part's words that appear in the cut name.
        # e.g. "Thighs" (1/1=100%) beats "Chicken Drumsticks" (1/2=50%) for cut "Chicken thighs"
        if any(_sep in _iname for _sep in [' Or ', ' OR ', ' or ']):
            for _sep in [' Or ', ' OR ', ' or ']:
                if _sep in _iname:
                    parts = [p.strip() for p in _iname.split(_sep)]
                    cut_words = set(_re.sub(r'[()]', '', d['name']).lower().split())
                    def _or_score(part):
                        words = [_re.sub(r'[^a-z]', '', w.lower()) for w in part.split() if len(w) > 3]
                        words = [w for w in words if w]
                        if not words:
                            return 0
                        return sum(1 for w in words if w in cut_words) / len(words)
                    _iname = max(parts, key=_or_score)
                    break
        item_name_raw = _iname[:55] + ('...' if len(_iname) > 55 else '')
        if d.get('origin_tag'):
            item_name_raw += f" ({d['origin_tag']})"
        expiry = format_valid_to(d.get('valid_to', ''))
        # Prefer retailer_url for store link if available
        retailer_url = d.get('retailer_url', '')
        if retailer_url:
            store_html = f'<a href="{retailer_url}" style="color:inherit;text-decoration:underline;text-underline-offset:2px">{d["store"]} ↗</a>'
            store_line = store_html + (f' · {expiry}' if expiry else '')
        else:
            store_line = store_link(d['store'], expiry)
        _furl = d.get('flipp_url', '')
        if show_verify:
            if _furl:
                flipp_verify = f' · <a href="{_furl}" style="color:inherit;text-decoration:underline;text-underline-offset:2px;font-size:11px">verify ↗</a>'
            else:
                flipp_verify = ' · <span style="color:#C00;font-size:11px">No Flipp verify link available</span>'
            if d.get('postal_code'):
                flipp_verify += f' · <span style="font-size:11px">postal: {d["postal_code"]}</span>'
        else:
            flipp_verify = ''
        # Improve price/unit display logic
        raw_unit = d.get('raw_unit', 'kg')
        is_per_kg = raw_unit not in ('pkg', 'unit', 'each')
        is_case = raw_unit.startswith('bag_')
        # d["price"] is always price_per_kg. Convert back to /lb if that's the original unit.
        if is_case and d.get('raw_price'):
            # Case/bag items: show the original case price (e.g. "$6.97 per case")
            try:
                case_price = float(d['raw_price'])
            except (ValueError, TypeError):
                case_price = d['price'] / 2.20462
            primary_price = f'${case_price:.2f} per unit'
            kg_price = f'${d["price"]:.2f}/kg'
            kg_span = f'  <span style="font-size:18px;font-weight:400;color:rgba(255,255,255,0.5)">{kg_price}</span>'
            kg_span2 = f'<span style="font-size:14px;font-weight:400;color:#8A8680;font-family:monospace">{kg_price}</span> '
        elif raw_unit in ('lb', 'defaulted_lb'):
            lb_price = f'${d["price"]/2.20462:.2f}/lb'
            kg_price = f'${d["price"]:.2f}/kg'
            primary_price = lb_price
            kg_span = f'  <span style="font-size:18px;font-weight:400;color:rgba(255,255,255,0.5)">{kg_price}</span>'
            kg_span2 = f'<span style="font-size:14px;font-weight:400;color:#8A8680;font-family:monospace">{kg_price}</span> '
        elif is_per_kg:
            lb_price = f'${d["price"]/2.20462:.2f}/lb'
            kg_price = f'${d["price"]:.2f}/kg'
            primary_price = lb_price
            kg_span = f'  <span style="font-size:18px;font-weight:400;color:rgba(255,255,255,0.5)">{kg_price}</span>'
            kg_span2 = f'<span style="font-size:14px;font-weight:400;color:#8A8680;font-family:monospace">{kg_price}</span> '
        elif raw_unit in ('pkg', 'unit', 'each') and d.get('raw_price'):
            try:
                pkg_price = float(d['raw_price'])
            except (ValueError, TypeError):
                pkg_price = d['price']
            primary_price = f'${pkg_price:.2f} per unit'
            kg_price = f'${d["price"]:.2f}/kg'
            kg_span = f'  <span style="font-size:18px;font-weight:400;color:rgba(255,255,255,0.5)">{kg_price}</span>'
            kg_span2 = f'<span style="font-size:14px;font-weight:400;color:#8A8680;font-family:monospace">{kg_price}</span> '
        else:
            primary_price = f'${d["price"]:.2f}'
            kg_span = ''
            kg_span2 = ''
        pct_below  = f'{abs(d["pct"]):.0f}'
        # Label text depends on what we're comparing against
        src = d.get('source', 'flipp')
        if src == 'retail_baseline':
            pct_label_long  = 'below typical Ontario shelf price'
            pct_label_short = 'below shelf avg'
        elif src == 'statcan':
            pct_label_long  = 'below the Ontario average'
            pct_label_short = 'below avg'
        else:
            pct_label_long  = 'below typical flyer prices'
            pct_label_short = 'below flyer avg'

        if i == 0:
            deal_rows += (
                f'<tr><td style="padding:12px 14px 10px">'
                f'<table width="100%" cellpadding="0" cellspacing="0" style="background:#0D0D0D;border-radius:12px">'
                f'<tr><td class="dw-inner" style="padding:18px 16px">'
                f'<div class="dw-label" style="font-size:15px;letter-spacing:0.1em;text-transform:uppercase;color:rgba(255,255,255,0.4);font-family:monospace;margin-bottom:12px">Deal of the week</div>'
                f'<div style="font-size:28px;margin-bottom:10px">{em}</div>'
                f'<div class="dw-name" style="font-size:28px;font-weight:700;color:#FAFAF7;margin-bottom:5px;line-height:1.2">{d["name"]}</div>'
                f'<div class="dw-desc" style="font-size:17px;color:rgba(255,255,255,0.55);margin-bottom:7px;line-height:1.3">{item_name_raw}</div>'
                f'<div class="dw-meta" style="font-size:16px;color:rgba(255,255,255,0.4);font-family:monospace;margin-bottom:16px">{store_line}{flipp_verify}</div>'
                f'<div class="dw-price" style="font-size:40px;font-weight:700;color:#FAFAF7;font-family:monospace;margin-bottom:3px">{primary_price}</div>'
                f'<div style="font-size:18px;color:rgba(255,255,255,0.45);font-family:monospace;margin-bottom:12px">{kg_price if is_per_kg or raw_unit=="lb" else ""}</div>'
                f'<div class="dw-pct" style="font-size:19px;font-weight:700;color:#5DCAA5;font-family:monospace">{check} {pct_below}% {pct_label_long}</div>'
                + (f'<div style="font-size:14px;color:rgba(255,255,255,0.5);font-family:monospace;margin-top:4px">Lowest price in 8 weeks</div>' if d.get('lowest_8wk') else '')
                + f'{_price_match_html(d, dark=True)}'
                f'</td></tr></table></td></tr>'
                + upgrade_block +
                f'<tr><td style="padding:10px 14px 6px">'
                f'<div class="also-label" style="font-size:15px;letter-spacing:0.08em;text-transform:uppercase;color:#8A8680;font-family:monospace">Also worth buying this week</div>'
                f'</td></tr>'
            )
        else:
            deal_rows += (
                f'<tr><td class="li-row" style="padding:14px 18px;border-top:1px solid #E8E6DF">'
                f'<table width="100%" cellpadding="0" cellspacing="0"><tr>'
                f'<td width="64" style="vertical-align:top;padding-right:16px">'
                f'<div style="width:56px;height:56px;border-radius:12px;background:#F2F1EC;text-align:center;line-height:56px;font-size:30px">{em}</div>'
                f'</td>'
                f'<td style="vertical-align:top">'
                f'<div class="li-name" style="font-size:24px;font-weight:700;color:#0D0D0D;margin-bottom:4px;line-height:1.2">{d["name"]}</div>'
                f'<div class="li-desc" style="font-size:17px;color:#555555;margin-bottom:4px;line-height:1.3">{item_name_raw}</div>'
                f'<div class="li-meta" style="font-size:16px;color:#8A8680;font-family:monospace;margin-bottom:12px">{store_line}{flipp_verify}</div>'
                f'<div class="li-price" style="font-size:28px;font-weight:700;color:#0D0D0D;font-family:monospace;margin-bottom:2px">{primary_price}</div>'
                f'<div style="font-size:15px;color:#8A8680;font-family:monospace;margin-bottom:5px">{kg_price if is_per_kg or raw_unit=="lb" else ""}</div>'
                f'<div style="font-size:16px;font-weight:700;color:{color};font-family:monospace">{check} {pct_below}% {pct_label_short}</div>'
                + (f'<div style="font-size:13px;color:#8A8680;font-family:monospace;margin-top:3px">Lowest price in 8 weeks</div>' if d.get('lowest_8wk') else '')
                + f'{_price_match_html(d, dark=False)}'
                f'</td></tr></table></td></tr>'
            )
            if not paid and i == 5:
                deal_rows += midlist_cta

    if not deal_rows:
        deal_rows = '<tr><td style="padding:2rem;text-align:center;color:#8A8680">No deals 15%+ below average this week.</td></tr>'

    # Build best-store blurb
    best_store_blurb = (
        '<tr><td style="padding:16px 18px 8px">'
        '<table width="100%" cellpadding="0" cellspacing="0" style="background:#F2F1EC;border-radius:10px">'
        '<tr><td style="padding:16px 18px">'
        '<div style="font-size:15px;font-weight:700;color:#0D0D0D;margin-bottom:8px">🏪 Best single stop this week</div>'
        '<div style="font-size:15px;color:#4A4740;line-height:1.6">'
        'No Frills or Real Canadian Superstore. Both will price match almost everything on this list. '
        'Bring the flyer screenshots and you can hopefully get 4+ of these deals in one trip without driving all over town.</div>'
        '<div style="font-size:13px;color:#8A8680;font-family:monospace;margin-top:10px;line-height:1.6">'
        'Price matching requires showing a digital or print flyer at the till. Same brand, size, and weight. '
        'Always confirm in-store. YMMV</div>'
        '</td></tr></table></td></tr>'
    )

    # Load static template and fill placeholders
    with open(EMAIL_TEMPLATE) as f:
        tmpl = f.read()

    html = tmpl.replace('{{WEEK_STR}}', week_str)
    html = html.replace('{{PERIOD}}', period)
    html = html.replace('{{SUBJECT}}', subject)
    html = html.replace('{{DEAL_ROWS}}', deal_rows)
    html = html.replace('{{BEST_STORE_BLURB}}', best_store_blurb)
    html = html.replace('{{HEADLINE}}', headline)
    html = html.replace('{{TEASER_ROW}}', teaser_row)
    html = html.replace('{{UPGRADE_BLOCK}}', upgrade_block)
    manage_sub = (
        '<div style="margin-top:14px;font-size:13px;color:#8A8680;font-family:monospace">'
        '<a href="https://billing.stripe.com/p/login/00w6oH5y72Ys5KT0cnd7q00" style="color:#8A8680">Manage your subscription</a>'
        '</div>'
    ) if paid else ''
    html = html.replace('{{MANAGE_SUBSCRIPTION}}', manage_sub)

    return subject, html


def create_draft(subject, html_content, group_id=None, label='digest'):
    group_id = group_id or ONTARIO_GROUP_ID
    if not MAILERLITE_API_KEY:
        out = os.path.join(DATA_DIR, f'{label}_draft.html')
        print(f"No MAILERLITE_API_KEY — saving email HTML to data/{label}_draft.html instead")
        with open(out, 'w') as f:
            f.write(html_content)
        return

    payload = json.dumps({
        'type':     'regular',
        'status':   'draft',
        'name':     f'Weekly Digest {TODAY.isoformat()}' + (' — Paid Top 20' if group_id == PAID_GROUP_ID else ''),
        'language': {'id': 1},
        'emails': [{
            'subject':   subject,
            'from_name': FROM_NAME,
            'from':      FROM_EMAIL,
            'reply_to':  FROM_EMAIL,
            'content':   html_content,
        }],
        'groups': [group_id],
    }).encode('utf-8')

    req = urllib.request.Request(
        'https://connect.mailerlite.com/api/campaigns',
        data    = payload,
        headers = {
            'Content-Type':  'application/json',
            'Accept':        'application/json',
            'Authorization': f'Bearer {MAILERLITE_API_KEY}',
        }
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read())
        campaign_id = data.get('data', {}).get('id', '?')
        print(f"✓ Draft campaign created in MailerLite — ID: {campaign_id}")
        print(f"  Review at: https://dashboard.mailerlite.com/campaigns/{campaign_id}")
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"✗ MailerLite API error {e.code}: {body[:300]}")



import sys

# ── Rejection audit table (appended to review page) ──────────────────────────
def build_rejection_html(rejected):
    """
    Build an HTML audit table of items that were collected this week but
    did not make the digest.  Appended to digest_review.html so you can
    spot false-positive filter rejections every week without reading logs.
    """
    from collections import defaultdict

    SECTIONS = [
        ('close_miss',  'Close misses (< 15% below avg)',    '#fff3cd', '#856404'),
        ('range',       'Price outside expected range ⚠️',   '#f8d7da', '#721c24'),
        ('bad_data',    'Likely bad data ⛔',                '#f8d7da', '#721c24'),
        ('processed',   'Deli / processed / frozen branded', '#e8f4f8', '#2c5f6e'),
    ]

    by_reason = defaultdict(list)
    for r in rejected:
        by_reason[r['reason_key']].append(r)

    total = sum(len(v) for v in by_reason.values())

    html = f'''
<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
            margin:40px auto;max-width:900px;padding:20px 24px;
            border-top:3px solid #ddd">
  <h2 style="color:#333;margin-bottom:4px">🔍 Audit: Not Included This Week</h2>
  <p style="color:#888;font-size:14px;margin-top:0">
    {total} item(s) collected but filtered out.
    Review weekly to catch false positives — especially the orange sections.
  </p>
'''

    for reason_key, label, bg, fg in SECTIONS:
        items = by_reason.get(reason_key)
        if not items:
            continue
        items_sorted = sorted(items, key=lambda x: x.get('pct') or 0)
        html += f'''
  <h3 style="color:{fg};background:{bg};padding:8px 14px;border-radius:4px;
             margin-top:28px;margin-bottom:0;font-size:15px">
    {label} &mdash; {len(items)} item(s)
  </h3>
  <table style="width:100%;border-collapse:collapse;font-size:13px;margin-bottom:8px">
    <thead>
      <tr style="background:#f5f5f5">
        <th style="padding:6px 8px;text-align:left;border-bottom:1px solid #ddd;font-weight:600">Flipp description</th>
        <th style="padding:6px 8px;text-align:left;border-bottom:1px solid #ddd;font-weight:600">Store</th>
        <th style="padding:6px 8px;text-align:right;border-bottom:1px solid #ddd;font-weight:600">$/kg</th>
        <th style="padding:6px 8px;text-align:right;border-bottom:1px solid #ddd;font-weight:600">Avg</th>
        <th style="padding:6px 8px;text-align:right;border-bottom:1px solid #ddd;font-weight:600">vs avg</th>
        <th style="padding:6px 8px;text-align:left;border-bottom:1px solid #ddd;font-weight:600">Source</th>
        <th style="padding:6px 8px;text-align:left;border-bottom:1px solid #ddd;font-weight:600">Note</th>
      </tr>
    </thead>
    <tbody>'''
        for i, r in enumerate(items_sorted):
            row_bg    = '#fff' if i % 2 == 0 else '#fafafa'
            price_str = f"${r['price']:.2f}" if r.get('price') is not None else '—'
            avg_str   = f"${r['avg']:.2f}"   if r.get('avg')   is not None else '—'
            pct_val   = r.get('pct')
            pct_str   = f"{pct_val:+.1f}%"   if pct_val  is not None else '—'
            item_disp = (r.get('item_name') or r.get('cut_name') or '').title()
            html += f'''
      <tr style="background:{row_bg}">
        <td style="padding:5px 8px;border-bottom:1px solid #eee;max-width:280px;word-break:break-word">{item_disp}</td>
        <td style="padding:5px 8px;border-bottom:1px solid #eee">{r.get('store','')}</td>
        <td style="padding:5px 8px;border-bottom:1px solid #eee;text-align:right;font-variant-numeric:tabular-nums">{price_str}</td>
        <td style="padding:5px 8px;border-bottom:1px solid #eee;text-align:right;font-variant-numeric:tabular-nums;color:#888">{avg_str}</td>
        <td style="padding:5px 8px;border-bottom:1px solid #eee;text-align:right;font-variant-numeric:tabular-nums">{pct_str}</td>
        <td style="padding:5px 8px;border-bottom:1px solid #eee;color:#888">{r.get('source','')}</td>
        <td style="padding:5px 8px;border-bottom:1px solid #eee;color:#888">{r.get('note','')}</td>
      </tr>'''
        html += '\n    </tbody>\n  </table>\n'

    html += '</div>\n'
    return html


def main():
    review_mode = '--review-page' in sys.argv
    # Only build digest on Thursdays (weekday() == 3) unless forced or review mode
    force = os.environ.get('FORCE_DIGEST', '').lower() == 'true'
    if not review_mode and TODAY.weekday() != 3 and not force:
        print(f"Today is {TODAY.strftime('%A')} — digest only runs on Thursdays. Skipping.")
        return
    print(f"Building digest for week of {TODAY.isoformat()}...{' (review mode)' if review_mode else ''}")

    statcan    = load_statcan()
    flipp      = load_flipp()
    baselines  = load_retail_baselines()
    print(f"StatCan products: {len(statcan)}  |  Flipp averages: {len(flipp)}  |  Retail baselines: {len(baselines)}")

    if review_mode:
        deals, rejected = score_deals(statcan, flipp, baselines=baselines, limit=50)
    else:
        deals, rejected = score_deals(statcan, flipp, baselines=baselines, limit=20)
        # Thin week: not enough genuine (15%+) deals for a full paid top 20.
        # Backfill with the next-best near-misses (still real discounts, just
        # under the usual bar) rather than padding with weak/irrelevant items.
        if len(deals) < 20:
            deals_extended, _ = score_deals(statcan, flipp, baselines=baselines, limit=50, min_pct=-10)
            existing_keys = {d['key'] for d in deals}
            for d in deals_extended:
                if len(deals) >= 20:
                    break
                if d['key'] not in existing_keys:
                    print(f"  [backfill] Adding near-miss for paid top 20: {d['name']} @ {d['store']} ({d['pct']:+.1f}%)")
                    deals.append(d)
                    existing_keys.add(d['key'])

    print(f"Deals found: {len(deals)}")
    for d in deals:
        print(f"  {d['name']} @ {d['store']}: ${d['price']:.2f}/kg ({d['pct']:+.1f}%)")

    if not deals:
        print("No deals this week — skipping draft creation.")
        return

    with open(STATCAN_FILE) as f:
        period = json.load(f).get('period', 'unknown')

    if review_mode:
        _, html_review = build_email_html(deals, period, show_verify=True)
        review_path = os.path.join(DATA_DIR, 'digest_review.html')
        with open(review_path, 'w') as f:
            f.write(html_review + build_rejection_html(rejected))
        print(f"✓ Saved review page to data/digest_review.html")
        print(f"  Open data/digest_review.html in your browser to review the top 50 deals.")
        return

    top10 = deals[:10]
    top20 = deals[:20]

    # Free top 10 digest
    subject, html        = build_email_html(top10, period, show_verify=False, paid=False)
    _,       html_verify = build_email_html(top10, period, show_verify=True,  paid=False)
    print(f"\nSubject (free): {subject}")
    create_draft(subject, html, group_id=ONTARIO_GROUP_ID, label='digest')

    # Paid top 20 digest
    if PAID_GROUP_ID:
        subject_paid, html_paid = build_email_html(top20, period, show_verify=False, paid=True)
        print(f"Subject (paid): {subject_paid}")
        create_draft(subject_paid, html_paid, group_id=PAID_GROUP_ID, label='digest_paid')
        paid_path = os.path.join(DATA_DIR, PAID_TOP20_FILE)
        with open(paid_path, 'w') as f:
            f.write(html_paid)
        print(f"✓ Saved paid top 20 to data/{PAID_TOP20_FILE}")
        print(f"  Share at: {SITE_URL}/{PAID_TOP20_FILE.replace('digest_', '')}")
    else:
        print("⚠ PAID_GROUP_ID not set — skipping paid draft")

    # Save public version as thisweek.html
    thisweek_path = os.path.join(DATA_DIR, 'digest_thisweek.html')
    with open(thisweek_path, 'w') as f:
        f.write(html)
    print(f"✓ Saved to data/digest_thisweek.html")

    # Save verify version to secret URL for pre-send review
    verify_path = os.path.join(DATA_DIR, VERIFY_FILE)
    with open(verify_path, 'w') as f:
        f.write(html_verify)
    print(f"✓ Saved verify copy to data/{VERIFY_FILE}")
    print(f"  Review at: {SITE_URL}/{VERIFY_FILE.replace('digest_', '')}")

if __name__ == '__main__':
    main()
