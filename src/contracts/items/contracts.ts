import { Lexicons, type LexiconDoc } from '@atproto/lexicon'
import defs from './app.iriai.proto.defs.json' with { type: 'json' }
import location from './app.iriai.proto.location.json' with { type: 'json' }
import place from './app.iriai.proto.place.json' with { type: 'json' }
import post from './app.iriai.proto.post.json' with { type: 'json' }
import event from './community.lexicon.calendar.event.json' with { type: 'json' }
import geo from './community.lexicon.location.geo.json' with { type: 'json' }
import address from './community.lexicon.location.address.json' with { type: 'json' }
import fsq from './community.lexicon.location.fsq.json' with { type: 'json' }
import hthree from './community.lexicon.location.hthree.json' with { type: 'json' }
import communityPlace from './community.lexicon.location.place.json' with { type: 'json' }

export const locationNsid = location.id
export const lexicons = new Lexicons([defs, location, place, post, event, geo, address, fsq, hthree, communityPlace] as unknown as LexiconDoc[])
