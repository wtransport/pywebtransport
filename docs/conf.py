"""Documentation configuration."""

project = "PyWebTransport"
copyright = "2025-2026 The WTransport Authors"

extensions = ["sphinx.ext.autodoc"]

autodoc_default_options = {"inherited-members": "BaseException,int,str", "members": True, "undoc-members": True}

html_copy_source = False
html_domain_indices = False
html_favicon = "assets/favicon.svg"
html_sidebars = {"**": ["about.html", "searchfield.html", "navigation.html"]}
html_static_path = ["_static"]
html_theme_options = {
    "body_text": "#000",
    "code_bg": "transparent",
    "highlight_bg": "#eee",
    "link": "#000",
    "link_hover": "#000",
    "show_powered_by": False,
    "sidebar_width": "280px",
}
html_use_index = False
