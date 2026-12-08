# Alpha Companion

Alpha Companion saves your Grand Exchange offer activity on your device, even while Alpha Desktop is closed. You place and confirm every GE offer yourself.

## What gets recorded?

Companion observes GE offers directly. When your backpack changes, it checks only your coins and platinum tokens. Market price monitoring works independently of backpack sync.

## Sync your backpack

While logged in, open **Alpha Companion inventory** on the RuneLite toolbar and click **Sync Inventory** to save a snapshot of your backpack. Your recorded holdings show what you carried at the time of that sync.

For automatic snapshots, open the **Alpha Companion** plugin settings and turn on **Hourly inventory sync**. It defaults to off. The first automatic snapshot waits until you have been logged in with the setting enabled for a full hour. Turn it off again to return to manual sync. To stop all new collection, disable **Alpha Companion** in the RuneLite plugin list.

## Use with Alpha Desktop

You can use Companion on its own to save observations locally. To import them, you’ll need a version of Alpha Desktop that supports scoped inventory sync.

Leave **Alpha dataset ID** blank for local capture. To pair, enter the dataset ID supplied by your compatible Alpha Desktop. Observations waiting for import use local storage. If the pending storage limit is reached, Companion can miss new observations.

## Credits

The observation code is adapted from y5c’s GE Bridge (revision `d06edb51e2a1308f1b84b8248b4ffd01bde5ab32`). The [BSD 2-Clause licence](LICENSE) includes the original copyright notice, conditions and disclaimer.
