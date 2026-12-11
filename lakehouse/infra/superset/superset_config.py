# Superset overrides, loaded from /app/pythonpath. Anything not set here keeps
# Superset's default (SECRET_KEY still comes from SUPERSET_SECRET_KEY).

APP_NAME = "ReAdmit"
APP_ICON = "/static/assets/images/readmit-logo.svg"
LOGO_TARGET_PATH = "/superset/dashboard/readmissions/"
LOGO_TOOLTIP = "ReAdmit: hospital readmissions"

_BRAND = {
    "brandLogoUrl": APP_ICON,
    "brandLogoAlt": "ReAdmit",
    "brandLogoHref": LOGO_TARGET_PATH,
    "brandLogoHeight": "32px",
}

THEME_DEFAULT = {"algorithm": "default", "token": {**_BRAND, "colorPrimary": "#0E7C86"}}
THEME_DARK = {"algorithm": "dark", "token": {**_BRAND, "colorPrimary": "#2BB3BE"}}
