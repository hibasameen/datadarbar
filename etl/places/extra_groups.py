"""Indicator groups that originate in the ETL rather than in app.js.

curated_groups.json is lifted from app.js, which is where the site's indicator
vocabulary has lived. Anything ingested from here on is declared here instead:
the app will come to read its vocabulary from place_indicator_index, and a new
group should not have to be written into app.js first to be visible.

Same shape as a curated_groups.json entry.
"""

GROUPS = [
    {
        'group_key': 'migration',
        'topic': 'migration',
        # The design's ten Places topics were drawn before this data existed and
        # have no home for it. Emigration is labour migration in almost every
        # case, so Employment would do - but 9.9 million registered emigrants
        # reads oddly as a sub-topic of anything, and the series has its own
        # source, frame and period. Worth confirming as an eleventh topic.
        'topic_label': 'Migration',
        'group_label': 'Emigration — Bureau of Emigration',
        'dataset': 'Bureau of Emigration & Overseas Employment, via PBS 2026-09',
        'dp': {},
        'indicators': {
            'emigrants_registered':
                'Registered emigrants in the year',
            'emigrants_cumulative':
                'Registered emigrants, all years on record',
        },
    },
]

# Climate, heat, air, land, fire and water, from Adaad's Issue 4: declared in
# issue4_groups.py, which the hierarchy and the value builder also read.
from issue4_groups import vocab as _issue4_vocab
GROUPS += _issue4_vocab()

# The Agricultural Census 2024: farm structure, and livestock and machinery.
# Declared in build_agri_census.py, next to the expressions that make them.
from build_agri_census import vocab as _agri_vocab
GROUPS += _agri_vocab()

# Rural land ownership from PSLM 2019-20 Section G: who owns land, how much,
# who rents. Declared in build_pslm_land.py.
from build_pslm_land import vocab as _pslm_land_vocab
GROUPS += _pslm_land_vocab()

# Agricultural credit by district from the State Bank of Pakistan's half-yearly
# returns, full fiscal years 2007-08 to 2023-24. Declared in build_agri_credit.py.
from build_agri_credit import vocab as _agri_credit_vocab
GROUPS += _agri_credit_vocab()
