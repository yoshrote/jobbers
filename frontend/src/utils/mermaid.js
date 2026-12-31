import mermaid from 'mermaid'

// The one place mermaid is configured; pages import it from here. Without
// suppressErrorRendering, a diagram that fails to render also leaves mermaid's own
// "Syntax error" picture in the document body, where it outlives the page.
mermaid.initialize({ startOnLoad: false, theme: 'default', suppressErrorRendering: true })

export default mermaid
