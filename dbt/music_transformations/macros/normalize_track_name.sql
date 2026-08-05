{% macro normalize_track_name(column_name) %}
    NULLIF(TRIM(
        REGEXP_REPLACE(
            REGEXP_REPLACE(
                REGEXP_REPLACE(
                    LOWER(TRANSLATE({{ column_name }},
                     'áàãâäéèêëíìîïóòõôöúùûüçñÁÀÃÂÄÉÈÊËÍÌÎÏÓÒÕÔÖÚÙÛÜÇÑ',
                     'aaaaaeeeeiiiiooooouuuucnAAAAAEEEEIIIIOOOOOUUUUCN')),
                    '\\s*\\((feat\\.?|ft\\.?|with|live|remix|remaster(ed)?|radio edit|instrumental|bonus track|original|outro|intro|acoustic|version|ao vivo)[^)]*\\)\\s*$',
                    ''
                ),
                '[^a-z0-9 ]',
                ''
            ),
            '\\s+',
            ' '
        )
    ),
    ''
    )
{% endmacro %}